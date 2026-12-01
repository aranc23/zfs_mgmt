require "easy_talk"
require "json_schemer"
require "tomlrb"
require "deep_merge/core"
require "json"
require "zfs_mgmt/zfs"

module ZfsMgmt
  class ConfigError < StandardError; end

  class Config
    include EasyTalk::Model

    TOP_LEVEL_KEYS = %w[excludes overrides ssh_config mbuffer mbuffer_size hold hold_tag zfs].freeze
    JSON_SCHEMA_DRAFT = "http://json-schema.org/draft-07/schema#"
    JSON_SCHEMA_URL = "https://raw.githubusercontent.com/aranc23/zfs_mgmt/master/schema/config.schema.json"

    define_schema do
      title "Config"
      description "Top-level zfsmgr configuration loaded from TOML files"

      property :excludes, T::Array[String], optional: true,
        description: "ZFS properties to exclude on zfs recv (-x)"
      property :overrides, T::Hash[String, String], optional: true,
        description: "ZFS property overrides to set on zfs recv (-o property=value)"
      property :ssh_config, T::Hash[String, String], optional: true,
        description: "SSH options passed via -o option=value (merged with BatchMode=yes default)"
      property :mbuffer, T::Boolean, optional: true,
        description: "Whether to insert mbuffer between zfs send and zfs recv (defaults to true)"
      property :mbuffer_size, String, optional: true,
        description: "Buffer size passed to mbuffer -m option (e.g. 512M, 1G)"
      property :hold, T::Boolean, optional: true,
        description: "Whether to automatically manage ZFS snapshot holds during zfs send/recv (defaults to false)"
      property :hold_tag, String, optional: true, pattern: '\A\S+\z',
        description: 'ZFS hold tag prefix used for automatic snapshot hold management (defaults to "zfsmgmt"; scoped per transfer leg as <hold_tag>:send:<host>:<dataset> or <hold_tag>:recv:<host>:<dataset>)'
      property :zfs, T::Hash[String, ZfsMgmt::Zfs], optional: true,
        description: "Per-dataset ZFS configuration keyed by dataset name"
    end

    validate :validate_with_json_schemer
    validate :validate_hold_mutual_exclusion

    def initialize(attributes = {}, file_sources: nil)
      @raw_zfs = {}
      @file_sources = file_sources
      @raw_attributes = normalize_raw_attributes(attributes || {})
      raw_attrs = (attributes || {}).each_with_object({}) { |(k, v), h| h[k.to_s] = v }

      raw_attrs.each_key do |k|
        next if TOP_LEVEL_KEYS.include?(k)

        ZfsMgmt.logger&.warn("unknown config key '#{k}'")
      end

      super_attrs = {}
      super_attrs[:excludes] = raw_attrs.key?("excludes") ? raw_attrs["excludes"] : []
      if raw_attrs.key?("overrides")
        raw_overrides = raw_attrs["overrides"]
        super_attrs[:overrides] = if raw_overrides.is_a?(Hash)
          raw_overrides.each_with_object({}) { |(k, v), h| h[k.to_s] = v }
        else
          raw_overrides
        end
      else
        super_attrs[:overrides] = {}
      end

      if raw_attrs.key?("ssh_config")
        raw_ssh_config = raw_attrs["ssh_config"]
        super_attrs[:ssh_config] = if raw_ssh_config.is_a?(Hash)
          raw_ssh_config.each_with_object({}) { |(k, v), h| h[k.to_s] = v }
        else
          raw_ssh_config
        end
      else
        super_attrs[:ssh_config] = {}
      end

      super_attrs[:mbuffer] = raw_attrs["mbuffer"] if raw_attrs.key?("mbuffer")
      super_attrs[:mbuffer_size] = raw_attrs["mbuffer_size"] if raw_attrs.key?("mbuffer_size")
      super_attrs[:hold] = raw_attrs["hold"] if raw_attrs.key?("hold")
      super_attrs[:hold_tag] = raw_attrs["hold_tag"] if raw_attrs.key?("hold_tag")

      if raw_attrs.key?("zfs")
        raw_zfs_input = raw_attrs["zfs"]
        super_attrs[:zfs] = if raw_zfs_input.is_a?(Hash)
          normalize_zfs_entries(raw_zfs_input)
        else
          raw_zfs_input
        end
      else
        super_attrs[:zfs] = {}
      end

      super(super_attrs)
    end

    def override_options
      return [] unless overrides.is_a?(Hash)

      overrides.reject { |_k, v| v == ZfsMgmt::KNOCKOUT_PREFIX }.map { |k, v| "#{k}=#{v}" }
    end

    def zfs_excludes_layers_for(dataset_name)
      layers = []
      dataset_ancestors(dataset_name).each do |ancestor|
        raw_entry = @raw_zfs[ancestor]
        next unless raw_entry&.key?("excludes")

        val = raw_entry["excludes"]
        if val.is_a?(Array) && val.all? { |item| item.is_a?(String) }
          layers << val
        end
      end
      layers
    end

    def zfs_overrides_layers_for(dataset_name)
      zfs_hash_layers_for(dataset_name, "overrides")
    end

    def zfs_ssh_config_layers_for(dataset_name)
      zfs_hash_layers_for(dataset_name, "ssh_config")
    end

    def top_level_origin_for(key)
      key_str = key.to_s
      return nil unless @raw_attributes.is_a?(Hash) && @raw_attributes.key?(key_str)

      val = @raw_attributes[key_str]
      if %w[excludes overrides ssh_config].include?(key_str)
        return nil if val.nil? || (val.respond_to?(:empty?) && val.empty?)
      elsif %w[mbuffer_size hold_tag].include?(key_str)
        return nil if val.nil? || val.to_s.empty?
      elsif val.nil?
        return nil
      end

      src = @file_sources&.dig(:top_level, key_str)
      if src.is_a?(Hash)
        paths = src.values.uniq
        paths.empty? ? "config" : paths.join(", ")
      else
        src || "config"
      end
    end

    def zfs_prop_origin_for(dataset_name, prop_key)
      key_str = prop_key.to_s
      winner = nil

      dataset_ancestors(dataset_name).each do |ancestor|
        raw_entry = @raw_zfs[ancestor]
        next unless raw_entry

        matched_key = match_zfs_entry_key(raw_entry, ancestor, dataset_name, key_str)
        next unless matched_key

        origin = @file_sources&.dig(:zfs, ancestor, matched_key) || "config"
        winner = {
          source: (ancestor == dataset_name) ? "local" : "inherited from #{ancestor}",
          origin: origin,
          ancestor: ancestor
        }
      end

      winner
    end

    def zfs_layer_sources_for(dataset_name, key)
      key_str = key.to_s
      layers = []

      dataset_ancestors(dataset_name).each do |ancestor|
        raw_entry = @raw_zfs[ancestor]
        next unless raw_entry

        val = raw_entry[key_str]
        next if val.nil?
        if key_str == "excludes"
          next unless val.is_a?(Array) && !val.empty? && val.all? { |item| item.is_a?(String) }
        else
          next unless val.is_a?(Hash) && !val.empty? && val.all? { |ok, ov| ok.is_a?(String) && ov.is_a?(String) }
        end

        src_entry = @file_sources&.dig(:zfs, ancestor, key_str)
        origin = if src_entry.is_a?(Hash)
          paths = src_entry.values.uniq
          paths.empty? ? "config" : paths.join(", ")
        else
          src_entry || "config"
        end

        layers << {
          source: (ancestor == dataset_name) ? "local" : "inherited from #{ancestor}",
          origin: origin
        }
      end

      layers
    end

    def zfs_props_for(dataset_name)
      result = {}
      ancestors = dataset_ancestors(dataset_name)
      return result if ancestors.empty?

      excludes_layers = []
      excludes_source = nil
      overrides_layers = []
      overrides_source = nil
      ssh_config_layers = []
      ssh_config_source = nil

      ancestors.each do |ancestor|
        raw_entry = @raw_zfs[ancestor]
        next unless raw_entry

        source = ((ancestor == dataset_name) ? "local" : "inherited from #{ancestor}")
        raw_entry.each do |k, v|
          next if v.nil?

          if k == "type"
            result["type"] = v.to_s if ancestor == dataset_name
            next
          end
          next if k == "name"

          if k == "excludes"
            if v.is_a?(Array) && v.all? { |item| item.is_a?(String) }
              excludes_layers << v
              excludes_source = source
            end
            next
          end

          if k == "overrides"
            if v.is_a?(Hash) && v.all? { |ok, ov| ok.is_a?(String) && ov.is_a?(String) }
              overrides_layers << v
              overrides_source = source
            end
            next
          end

          if k == "ssh_config"
            if v.is_a?(Hash) && v.all? { |sk, sv| sk.is_a?(String) && sv.is_a?(String) }
              ssh_config_layers << v
              ssh_config_source = source
            end
            next
          end

          if k == "snapshot_recursive"
            if v == true
              result["zfsmgmt:snapshot"] = "recursive"
              result["zfsmgmt:snapshot@source"] = source
            end
            next
          end

          if k == "destination"
            if v.is_a?(String)
              result["zfsmgmt:destination"] = v
              result["zfsmgmt:destination@source"] = source
            elsif v.is_a?(Array) && v.all? { |item| item.is_a?(String) }
              result["zfsmgmt:destination"] = v.dup
              result["zfsmgmt:destination@source"] = source
            end
            next
          end

          if k == "source"
            if v.is_a?(String)
              result["zfsmgmt:source"] = v
              result["zfsmgmt:source@source"] = source
            end
            next
          end

          prop_key = case k
          when "send_enabled" then "send"
          when "recv_enabled" then "recv"
          else k
          end
          next unless ZfsMgmt::Zfs::VALID_ZFS_PROPS.include?("zfsmgmt:#{prop_key}")

          str_val = case v
          when true then "true"
          when false then "false"
          else v.to_s
          end
          result["zfsmgmt:#{prop_key}"] = str_val
          result["zfsmgmt:#{prop_key}@source"] = source
        end
      end

      unless excludes_layers.empty?
        result["zfsmgmt:excludes"] = ZfsMgmt.merge_excludes(*excludes_layers, strip_knockouts: false)
        result["zfsmgmt:excludes@source"] = excludes_source
      end

      unless overrides_layers.empty?
        result["zfsmgmt:overrides"] = ZfsMgmt.merge_overrides(*overrides_layers, strip_knockouts: false)
        result["zfsmgmt:overrides@source"] = overrides_source
      end

      unless ssh_config_layers.empty?
        result["zfsmgmt:ssh_config"] = ZfsMgmt.merge_ssh_config(*ssh_config_layers, strip_knockouts: false)
        result["zfsmgmt:ssh_config@source"] = ssh_config_source
      end

      result
    end

    def self.from_hash(hash)
      new(hash || {})
    end

    def self.schema_path
      File.expand_path("../../schema/config.schema.json", __dir__)
    end

    def self.config_json_schema
      base = JSON.parse(JSON.generate(json_schema))
      schema = {
        "$schema" => JSON_SCHEMA_DRAFT,
        "$id" => JSON_SCHEMA_URL
      }.merge(base)

      zfs_schema = schema.dig("properties", "zfs", "additionalProperties")
      if zfs_schema.is_a?(Hash)
        if zfs_schema["required"].is_a?(Array)
          zfs_schema["required"].delete("name")
          zfs_schema.delete("required") if zfs_schema["required"].empty?
        end

        zfs_props = zfs_schema["properties"]
        if zfs_props.is_a?(Hash)
          zfs_props["snapshot"] = {
            "description" => 'Whether snapshots should be created for this dataset (true, false, "recursive", or "local")',
            "oneOf" => [
              {"type" => "boolean"},
              {"type" => "string", "enum" => %w[recursive local]}
            ],
            "default" => false
          }
          zfs_props["send"] = {
            "description" => 'Whether zfs send is enabled for this dataset (true, false, or "local")',
            "oneOf" => [
              {"type" => "boolean"},
              {"type" => "string", "enum" => %w[local]}
            ],
            "default" => false
          }
          zfs_props["destination"] = {
            "description" => "Destination ZFS dataset path(s) for zfs send/recv, optionally prefixed with [user@]host: (e.g. backup/tank, user@host:backup/tank, or an array of destinations)",
            "oneOf" => [
              {"type" => "string"},
              {"type" => "array", "items" => {"type" => "string"}}
            ]
          }
          zfs_props["recv"] = {
            "description" => 'Whether zfs recv is enabled for this dataset (true, false, or "local")',
            "oneOf" => [
              {"type" => "boolean"},
              {"type" => "string", "enum" => %w[local]}
            ],
            "default" => false
          }
        end

        zfs_schema["not"] = {
          "properties" => {
            "hold" => {"const" => true},
            "send_holds" => {"const" => true}
          },
          "required" => %w[hold send_holds]
        }
      end

      schema
    end

    def self.load_files(paths)
      merged = {}
      file_sources = {top_level: {}, zfs: {}}
      paths.sort.each do |path|
        begin
          parsed = Tomlrb.load_file(path)
        rescue Tomlrb::ParseError => e
          ZfsMgmt.logger&.error("failed to parse config file #{path}: #{e.message}")
          raise ConfigError, "failed to parse config file #{path}: #{e.message}"
        rescue SystemCallError => e
          ZfsMgmt.logger&.error("failed to read config file #{path}: #{e.message}")
          raise ConfigError, "failed to read config file #{path}: #{e.message}"
        end

        next if parsed.nil?
        unless parsed.is_a?(Hash)
          ZfsMgmt.logger&.error("invalid config file #{path}: expected top-level table")
          raise ConfigError, "invalid config file #{path}: expected top-level table"
        end

        record_file_sources(file_sources, parsed, path)
        DeepMerge.deep_merge!(parsed, merged, overwrite_arrays: true)
      end

      config = new(merged, file_sources: file_sources)
      unless config.valid?
        msg = "invalid configuration: #{config.errors.full_messages.join("; ")}"
        ZfsMgmt.logger&.error(msg)
        raise ConfigError, msg
      end
      config
    end

    def self.load_dir(dir)
      return new if dir.nil? || !Dir.exist?(dir)

      files = Dir.glob(File.join(dir, "*.toml")).sort
      load_files(files)
    end

    def self.validate_file(path)
      load_files([path])
      {path: path, valid: true, error: nil}
    rescue ConfigError => e
      {path: path, valid: false, error: e.message}
    end

    def self.json_schemer
      @json_schemer ||= JSONSchemer.schema(config_json_schema, regexp_resolver: "ecma")
    end

    def self.validate_schema(data)
      json_schemer.validate(data).map { |err| err["error"] || JSONSchemer::Errors.pretty(err) }
    end

    def self.record_file_sources(file_sources, parsed, path)
      parsed.each do |k, v|
        k_str = k.to_s
        if k_str == "zfs" && v.is_a?(Hash)
          v.each do |ds_name, ds_hash|
            next unless ds_hash.is_a?(Hash)

            ds_sources = (file_sources[:zfs][ds_name.to_s] ||= {})
            ds_hash.each do |dk, dv|
              dk_str = dk.to_s
              if (dk_str == "overrides" || dk_str == "ssh_config") && dv.is_a?(Hash)
                sub_sources = ds_sources[dk_str].is_a?(Hash) ? ds_sources[dk_str] : (ds_sources[dk_str] = {})
                dv.each_key { |subk| sub_sources[subk.to_s] = path }
              else
                ds_sources[dk_str] = path
              end
            end
          end
        elsif (k_str == "overrides" || k_str == "ssh_config") && v.is_a?(Hash)
          sub_sources = file_sources[:top_level][k_str].is_a?(Hash) ? file_sources[:top_level][k_str] : (file_sources[:top_level][k_str] = {})
          v.each_key { |subk| sub_sources[subk.to_s] = path }
        else
          file_sources[:top_level][k_str] = path
        end
      end
    end
    private_class_method :record_file_sources

    private

    def match_zfs_entry_key(raw_entry, ancestor, dataset_name, key_str)
      case key_str
      when "type"
        (ancestor == dataset_name && !raw_entry["type"].nil?) ? "type" : nil
      when "send"
        %w[send send_enabled].find { |k| !raw_entry[k].nil? }
      when "recv"
        %w[recv recv_enabled].find { |k| !raw_entry[k].nil? }
      when "snapshot"
        if !raw_entry["snapshot"].nil?
          "snapshot"
        elsif raw_entry["snapshot_recursive"] == true
          "snapshot_recursive"
        end
      when "snapshot_recursive"
        if !raw_entry["snapshot_recursive"].nil?
          "snapshot_recursive"
        elsif raw_entry["snapshot"] == "recursive"
          "snapshot"
        end
      else
        raw_entry[key_str].nil? ? nil : key_str
      end
    end

    def normalize_raw_attributes(value)
      case value
      when Hash
        value.each_with_object({}) { |(k, v), h| h[k.to_s] = normalize_raw_attributes(v) }
      when Array
        value.map { |v| normalize_raw_attributes(v) }
      when ZfsMgmt::Zfs
        extract_raw_from_model(value)
      else
        value
      end
    end

    def validate_with_json_schemer
      unless @raw_attributes.is_a?(Hash)
        errors.add(:base, "expected top-level table")
        return
      end

      self.class.json_schemer.validate(@raw_attributes).each do |err|
        pointer = err["data_pointer"].to_s
        segments = pointer.sub(/\A\//, "").split("/").map { |s| s.gsub("~1", "/").gsub("~0", "~") }
        top_key = segments.first
        message = err["error"] || JSONSchemer::Errors.pretty(err)

        if top_key == "zfs" && segments[1]
          errors.add(:zfs, "#{segments[1]}: #{message}")
        elsif TOP_LEVEL_KEYS.include?(top_key)
          errors.add(top_key.to_sym, message)
        else
          errors.add(:base, message)
        end
      end
    end

    def validate_hold_mutual_exclusion
      return unless zfs.is_a?(Hash)

      zfs.each do |ds_name, model|
        next unless model.is_a?(ZfsMgmt::Zfs)

        cfg_props = zfs_props_for(ds_name)
        effective_hold = if cfg_props.key?("zfsmgmt:hold")
          ZfsMgmt.prop_on?(cfg_props["zfsmgmt:hold"])
        elsif !hold.nil?
          hold == true
        else
          model.hold == true
        end
        if effective_hold && model.send_holds == true
          errors.add(:zfs, "#{ds_name}: hold and send_holds cannot both be enabled")
        end
      end
    end

    def zfs_hash_layers_for(dataset_name, key)
      layers = []
      dataset_ancestors(dataset_name).each do |ancestor|
        raw_entry = @raw_zfs[ancestor]
        next unless raw_entry&.key?(key)

        val = raw_entry[key]
        if val.is_a?(Hash) && val.all? { |k, v| k.is_a?(String) && v.is_a?(String) }
          layers << val
        end
      end
      layers
    end

    def dataset_ancestors(dataset_name)
      return [] if dataset_name.nil? || dataset_name.empty? || @raw_zfs.empty?

      parts = dataset_name.to_s.split("/")
      (0...parts.length).map { |i| parts[0..i].join("/") }
    end

    def normalize_zfs_entries(raw_zfs_input)
      models = {}
      deferred_raw = []

      raw_zfs_input.each do |ds_key, entry|
        ds_name = ds_key.to_s
        if entry.is_a?(ZfsMgmt::Zfs)
          @raw_zfs[ds_name] = extract_raw_from_model(entry)
          models[ds_name] = entry
        elsif entry.is_a?(Hash)
          @raw_zfs[ds_name] = filter_zfs_entry_keys(ds_name, entry)
          deferred_raw << ds_name
        else
          models[ds_name] = entry
        end
      end

      deferred_raw.each do |ds_name|
        models[ds_name] = ZfsMgmt::Zfs.from_zfs_props(ds_name, zfs_props_for(ds_name))
      end

      models
    end

    def filter_zfs_entry_keys(ds_name, hash)
      filtered = {}
      hash.each do |k, v|
        k_str = k.to_s
        unless ZfsMgmt::Zfs::VALID_CONFIG_KEYS.include?(k_str)
          ZfsMgmt.logger&.warn("unknown config property '#{k_str}' on #{ds_name}")
          next
        end
        filtered[k_str] = if (k_str == "overrides" || k_str == "ssh_config") && v.is_a?(Hash)
          v.each_with_object({}) { |(ok, ov), oh| oh[ok.to_s] = ov }
        else
          v
        end
      end
      filtered
    end

    def extract_raw_from_model(model)
      raw = {}
      provided = model.provided_attributes || Set.new
      provided.each do |attr|
        key = case attr
        when :send_enabled then "send"
        when :recv_enabled then "recv"
        else attr.to_s
        end
        raw[key] = model.public_send(attr)
      end
      raw["destination"] = model.destination_base if model.destination_base
      raw["source"] = model.source_base if model.source_base
      raw
    end
  end
end
