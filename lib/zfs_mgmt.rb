require "zfs_mgmt/version"
require "thor"
require "zfs_mgmt/zfs"
require "zfs_mgmt/config"
require "zfs_mgmt/restic"
require "zfs_mgmt/zfs_mgr"
require "pp"
require "date"
require "logger"
require "text-table"
require "open3"
require "filesize"
require "timeout"
require "pstore"
require "json"
require "fileutils"
require "socket"
require "digest"

module ZfsMgmt
  KNOCKOUT_PREFIX = "**".freeze
  DESTINATION_REMOTE_RE = /\A((?:[^@:\/\s]+@)?[^:\/\s]+):(.*)\z/

  DATE_PATTERNS = {
    "hourly" => "%F Hour %H",
    "daily" => "%F",
    "weekly" => "%Y Week %U", # week, starting on sunday
    "monthly" => "%Y-%m",
    "yearly" => "%Y"
  }.freeze

  TIME_PATTERN_MAP = DATE_PATTERNS.keys.each_with_object({}) do |tf, map|
    map[tf[0]] = tf
  end.freeze

  TIME_SPECS = {
    "s" => 1,
    "m" => 60,
    "h" => 60 * 60,
    "d" => 24 * 60 * 60,
    "w" => 7 * 24 * 60 * 60
  }.freeze

  PROPERTIES_XLATE = {
    "userrefs" => ->(x) { x.to_i },
    "creation" => ->(x) { x.to_i }
  }.freeze

  class << self
    attr_accessor :global_options, :config
    attr_writer :logger

    def logger
      @logger ||= Logger.new($stderr, progname: "zfs_mgmt")
    end
  end

  def self.parse_destination(dest)
    return [nil, nil] if dest.nil?

    str = dest.to_s
    if (m = DESTINATION_REMOTE_RE.match(str))
      [m[1], m[2]]
    else
      [nil, str]
    end
  end

  def self.format_destination(remote, path)
    return path if remote.nil? || remote.to_s.empty? || path.nil? || path.to_s.empty?

    "#{remote}:#{path}"
  end

  def self.parse_destinations(value)
    case value
    when nil
      []
    when String
      value.split(",").map(&:strip).reject(&:empty?).uniq
    when Array
      value.flat_map { |v| v.is_a?(String) ? v.split(",").map(&:strip) : [] }.reject(&:empty?).uniq
    else
      []
    end
  end

  def self.warn_deprecated_remote(context = nil)
    suffix = context ? " (#{context})" : ""
    ZfsMgmt.logger&.warn("remote option is deprecated#{suffix}; include the remote host in destination instead (e.g. user@host:pool/dataset)")
  end

  def self.parse_excludes(value)
    case value
    when nil
      []
    when String
      value.split(",").map(&:strip).reject(&:empty?)
    when Array
      value.map { |v| v.to_s.strip }.reject(&:empty?)
    else
      []
    end
  end

  DEFAULT_SSH_CONFIG = {"BatchMode" => "yes"}.freeze
  DEFAULT_HOLD_TAG = "zfsmgmt".freeze
  MAX_HOLD_TAG_LENGTH = 200
  CONFIG_SHOW_PROPERTIES = %w[
    type
    manage policy strategy minage matchsnaps ignoresnaps prefersnaps
    snapshot snapshot_recursive snap_prefix snap_timestamp
    send remote destination recv source
    send_intermediary send_backup send_compressed send_embed send_holds send_large_block send_props send_raw send_replicate
    recv_state recv_noop recv_drop_holds recv_unmount recv_discard_first recv_force
    excludes overrides ssh_config
    mbuffer mbuffer_size hold hold_tag
    restic_backup restic_repository
  ].freeze

  def self.parse_kv_entry(entry, context: nil, label: "override")
    str = entry.to_s.strip
    return nil if str.empty?
    return [KNOCKOUT_PREFIX, KNOCKOUT_PREFIX] if str == KNOCKOUT_PREFIX

    if str.include?("=")
      k, v = str.split("=", 2)
      k = k.strip
      v = v.strip
      if k.empty?
        target = context ? " on #{context}" : ""
        ZfsMgmt.logger&.warn("ignoring malformed #{label} '#{str}'#{target}")
        return nil
      end
      return [k, v]
    end

    if str.start_with?(KNOCKOUT_PREFIX)
      k = str[KNOCKOUT_PREFIX.length..].strip
      return [KNOCKOUT_PREFIX, KNOCKOUT_PREFIX] if k.empty?
      return [k, KNOCKOUT_PREFIX]
    end

    target = context ? " on #{context}" : ""
    ZfsMgmt.logger&.warn("ignoring malformed #{label} '#{str}'#{target}")
    nil
  end

  def self.parse_kv_map(value, context: nil, label: "override")
    case value
    when nil
      {}
    when Hash
      value.each_with_object({}) do |(k, v), h|
        key = k.to_s.strip
        next if key.empty?

        h[key] = v.to_s.strip
      end
    when String
      result = {}
      value.split(",").each do |part|
        parsed = parse_kv_entry(part, context: context, label: label)
        next unless parsed

        result[parsed[0]] = parsed[1]
      end
      result
    when Array
      result = {}
      value.each do |entry|
        parsed = parse_kv_entry(entry, context: context, label: label)
        next unless parsed

        result[parsed[0]] = parsed[1]
      end
      result
    else
      {}
    end
  end

  def self.parse_override_entry(entry, context: nil)
    parse_kv_entry(entry, context: context, label: "override")
  end

  def self.parse_overrides(value, context: nil)
    parse_kv_map(value, context: context, label: "override")
  end

  def self.parse_ssh_config(value, context: nil)
    parse_kv_map(value, context: context, label: "ssh_config")
  end

  def self.merge_excludes(*layers, strip_knockouts: true)
    result = []
    layers.each do |layer|
      next if layer.nil?

      parse_excludes(layer).each do |item|
        if item == KNOCKOUT_PREFIX
          result.clear
          result << KNOCKOUT_PREFIX unless strip_knockouts
        elsif item.start_with?(KNOCKOUT_PREFIX)
          target = item[KNOCKOUT_PREFIX.length..].strip
          next if target.empty?

          result.delete(target)
          unless strip_knockouts
            knockout_token = "#{KNOCKOUT_PREFIX}#{target}"
            result << knockout_token unless result.include?(knockout_token)
          end
        else
          result.delete("#{KNOCKOUT_PREFIX}#{item}")
          result << item unless result.include?(item)
        end
      end
    end
    result
  end

  def self.merge_overrides(*layers, strip_knockouts: true)
    result = {}
    layers.each do |layer|
      next if layer.nil?

      parse_overrides(layer).each do |k, v|
        if k == KNOCKOUT_PREFIX
          result.clear
          result[KNOCKOUT_PREFIX] = KNOCKOUT_PREFIX unless strip_knockouts
        elsif v == KNOCKOUT_PREFIX
          if strip_knockouts
            result.delete(k)
          else
            result[k] = KNOCKOUT_PREFIX
          end
        else
          result[k] = v
        end
      end
    end
    result
  end

  def self.merge_ssh_config(*layers, strip_knockouts: true)
    result = {}
    layers.each do |layer|
      next if layer.nil?

      parse_ssh_config(layer).each do |k, v|
        if k == KNOCKOUT_PREFIX
          result.clear
          result[KNOCKOUT_PREFIX] = KNOCKOUT_PREFIX unless strip_knockouts
        else
          result.delete_if { |existing_k, _| existing_k.downcase == k.downcase }
          if v == KNOCKOUT_PREFIX
            result[k] = KNOCKOUT_PREFIX unless strip_knockouts
          else
            result[k] = v
          end
        end
      end
    end
    result
  end

  def self.resolve_excludes(zfs_obj, cli_exclude = nil)
    layers = [zfs_obj.excludes]
    if config && !zfs_obj.config_merged?
      layers << config.excludes
      layers.concat(config.zfs_excludes_layers_for(zfs_obj.name))
    end
    layers << cli_exclude unless cli_exclude.nil?
    merge_excludes(*layers, strip_knockouts: true)
  end

  def self.resolve_overrides(zfs_obj, cli_option = nil)
    layers = [zfs_obj.overrides]
    if config && !zfs_obj.config_merged?
      layers << config.overrides
      layers.concat(config.zfs_overrides_layers_for(zfs_obj.name))
    end
    layers << cli_option unless cli_option.nil?
    merge_overrides(*layers, strip_knockouts: true)
  end

  def self.resolve_ssh_config(zfs_obj, extra_ssh_config = nil)
    layers = [DEFAULT_SSH_CONFIG, zfs_obj.ssh_config]
    if config && !zfs_obj.config_merged?
      layers << config.ssh_config
      layers.concat(config.zfs_ssh_config_layers_for(zfs_obj.name))
    end
    layers << extra_ssh_config unless extra_ssh_config.nil?
    merge_ssh_config(*layers, strip_knockouts: true)
  end

  def self.ssh_command_prefix(remote, ssh_config = DEFAULT_SSH_CONFIG)
    return [] if remote.nil? || remote.to_s.empty?

    com = ["ssh"]
    opts = ssh_config.nil? ? DEFAULT_SSH_CONFIG : ssh_config
    opts.each do |k, v|
      next if v == KNOCKOUT_PREFIX

      opt_str = "#{k}=#{v}"
      com.push("-o", /\s/.match?(opt_str) ? dq(opt_str) : opt_str)
    end
    com.push(remote)
    com
  end

  def self.build_zfs_from_props(zfs_name, props)
    ZfsMgmt::Zfs.from_zfs_props(zfs_name, merge_config_props(zfs_name, props), config_merged: !config.nil?)
  end

  def self.config_dir
    if global_options && global_options[:config_dir]
      return global_options[:config_dir]
    end
    if Process.euid == 0
      "/etc/zfsmgr"
    elsif ENV["XDG_CONFIG_HOME"] && !ENV["XDG_CONFIG_HOME"].empty?
      File.join(ENV["XDG_CONFIG_HOME"], "zfsmgr")
    else
      File.join(Dir.home, ".config", "zfsmgr")
    end
  end

  def self.load_config(dir = config_dir)
    self.config = ZfsMgmt::Config.load_dir(dir)
  end

  def self.validate_config(files: [], all: false, quiet: false, config_dir: nil, out: $stdout, err: $stderr)
    target_files = []
    dir = config_dir || self.config_dir
    if all && dir && Dir.exist?(dir)
      target_files.concat(Dir.glob(File.join(dir, "*.toml")).sort)
    end
    target_files.concat(Array(files))
    target_files.uniq!

    if !all && target_files.empty?
      err.puts("Error: specify one or more config files or --all") unless quiet
      return false
    end

    if all && target_files.empty?
      out.puts("No config files found in #{dir}") unless quiet
      return true
    end

    all_valid = true
    target_files.each do |path|
      result = ZfsMgmt::Config.validate_file(path)
      if result[:valid]
        out.puts("OK: #{path}") unless quiet
      else
        all_valid = false
        err.puts("INVALID: #{path}: #{result[:error]}") unless quiet
      end
    end

    if all_valid && target_files.length > 1
      begin
        ZfsMgmt::Config.load_files(target_files)
      rescue ConfigError => e
        all_valid = false
        err.puts("INVALID (merged): #{e.message}") unless quiet
      end
    end

    all_valid
  end

  def self.derived_config_for(zfs_name, raw_zfs_props = {}, show_all: false)
    raw_props = raw_zfs_props || {}
    merged_props = merge_config_props(zfs_name, raw_props)
    zfs = ZfsMgmt::Zfs.from_zfs_props(zfs_name, merged_props, config_merged: !config.nil?, raw_zfs_props: raw_props)

    rows = CONFIG_SHOW_PROPERTIES.each_with_object([]) do |prop_name, acc|
      row = build_config_show_row(zfs_name, zfs, raw_props, merged_props, prop_name, show_all: show_all)
      next if !show_all && !config_row_active?(row)

      acc << row
    end

    {name: zfs_name, zfs: zfs, properties: rows}
  end

  def self.config_show_entries(filter: ".+", show_all: false, local_datasets: nil)
    datasets = local_datasets.nil? ? zfsget(properties: ["all"]) : local_datasets
    all_names = datasets.keys.dup
    if config && config.zfs.is_a?(Hash)
      config.zfs.each_key do |ds_name|
        all_names << ds_name unless datasets.key?(ds_name)
      end
    end

    all_names.uniq
      .select { |name| match_filter?(name, filter) }
      .sort
      .map { |name| derived_config_for(name, datasets[name] || {}, show_all: show_all) }
  end

  def self.render_config_table(entries)
    return "" if entries.empty?

    entries.map do |entry|
      table = Text::Table.new
      rows = [
        [{value: entry[:name], colspan: 4, align: :center}],
        :separator,
        ["property", "value", "source", "origin"],
        :separator
      ]
      entry[:properties].each do |prop|
        rows << [
          prop[:property],
          format_config_table_value(prop[:value]),
          prop[:source],
          prop[:origin]
        ]
      end
      table.rows = rows
      table.to_s
    end.join("\n")
  end

  def self.render_config_toml(entries)
    return "" if entries.empty?

    blocks = entries.map do |entry|
      ds_header = "[zfs.#{JSON.generate(entry[:name])}]"
      lines = [ds_header]
      subtables = []

      entry[:properties].each do |prop|
        key = prop[:property]
        val = prop[:value]
        next if val.nil?

        if key == "overrides" || key == "ssh_config"
          if val.is_a?(Hash) && !val.empty?
            sub_lines = ["[zfs.#{JSON.generate(entry[:name])}.#{key}]"]
            val.each do |sub_k, sub_v|
              sub_lines << "#{toml_key(sub_k)} = #{JSON.generate(sub_v.to_s)}"
            end
            subtables << sub_lines.join("\n")
          end
        elsif key == "excludes"
          lines << "excludes = #{JSON.generate(val)}" unless val.empty?
        else
          lines << "#{key} = #{toml_value(val)}"
        end
      end

      ([lines.join("\n")] + subtables).join("\n")
    end

    "#{blocks.join("\n\n")}\n"
  end

  def self.config_show(filter: ".+", format: "table", show_all: false, local_datasets: nil, out: $stdout)
    entries = config_show_entries(filter: filter, show_all: show_all, local_datasets: local_datasets)
    rendered = (format == "toml") ? render_config_toml(entries) : render_config_table(entries)
    out.print(rendered) unless rendered.empty?
    rendered
  end

  def self.build_config_show_row(zfs_name, zfs, raw_props, merged_props, prop_name, show_all: false)
    val = case prop_name
    when "send" then zfs.send_enabled
    when "recv" then zfs.recv_enabled
    when "excludes" then resolve_excludes(zfs)
    when "overrides" then resolve_overrides(zfs)
    when "ssh_config" then resolve_ssh_config(zfs)
    when "hold_tag"
      tag = zfs.hold_tag
      if tag && !tag.to_s.empty?
        tag
      elsif zfs.hold || show_all
        DEFAULT_HOLD_TAG
      end
    else
      zfs.public_send(prop_name)
    end

    source, origin, explicit = resolve_prop_provenance(zfs_name, zfs, raw_props, merged_props, prop_name, val)
    {
      property: prop_name,
      value: val,
      source: source,
      origin: origin,
      explicit: explicit
    }
  end
  private_class_method :build_config_show_row

  def self.resolve_prop_provenance(zfs_name, zfs, raw_props, merged_props, prop_name, val)
    if prop_name == "type"
      cfg_info = config&.zfs_prop_origin_for(zfs_name, "type")
      return [cfg_info[:source], cfg_info[:origin], true] if cfg_info
      return ["local", "zfs", true] if raw_props.key?("type") && !raw_props["type"].nil?
      return ["default", "default", false]
    end

    if %w[excludes overrides ssh_config].include?(prop_name)
      return resolve_merged_prop_provenance(zfs_name, raw_props, prop_name, val)
    end

    if %w[send recv].include?(prop_name)
      rep_src = merged_props["zfsmgmt:send_replicate@source"]
      if prop_on?(merged_props["zfsmgmt:send_replicate"]) && rep_src && rep_src != "local"
        rep_cfg = config&.zfs_prop_origin_for(zfs_name, "send_replicate")
        rep_origin = rep_cfg ? rep_cfg[:origin] : "zfs property"
        return ["#{rep_src} (send_replicate)", rep_origin, true]
      end
    end

    cfg_info = config&.zfs_prop_origin_for(zfs_name, prop_name)
    return [cfg_info[:source], cfg_info[:origin], true] if cfg_info

    if %w[mbuffer mbuffer_size hold hold_tag].include?(prop_name)
      top_origin = config&.top_level_origin_for(prop_name)
      return ["top-level", top_origin, true] if top_origin
    end

    zfs_key = "zfsmgmt:#{prop_name}"
    if raw_props.key?(zfs_key) && !raw_props[zfs_key].nil?
      zfs_src = raw_props["#{zfs_key}@source"] || "local"
      return [zfs_src, "zfs property", true]
    end

    ["default", "default", false]
  end
  private_class_method :resolve_prop_provenance

  def self.resolve_merged_prop_provenance(zfs_name, raw_props, prop_name, val)
    layers = []
    zfs_key = "zfsmgmt:#{prop_name}"
    raw_zfs_val = raw_props[zfs_key]
    if raw_zfs_val && !raw_zfs_val.to_s.strip.empty?
      layers << {
        source: raw_props["#{zfs_key}@source"] || "local",
        origin: "zfs property"
      }
    end

    top_origin = config&.top_level_origin_for(prop_name)
    layers << {source: "top-level", origin: top_origin} if top_origin

    cfg_layers = config ? config.zfs_layer_sources_for(zfs_name, prop_name) : []
    layers.concat(cfg_layers)

    if prop_name == "ssh_config" && val.is_a?(Hash) && val["BatchMode"] == DEFAULT_SSH_CONFIG["BatchMode"] && !ssh_config_touches_batch_mode?(raw_zfs_val, zfs_name)
      layers.unshift(source: "default", origin: "default") unless layers.empty?
    end

    if layers.empty?
      return ["default", "default", false]
    end

    explicit = layers.any? { |l| l[:origin] != "default" }
    sources = layers.map { |l| l[:source] }.uniq.join(", ")
    origins = layers.map { |l| l[:origin] }.uniq.join(", ")
    [sources, origins, explicit]
  end
  private_class_method :resolve_merged_prop_provenance

  def self.ssh_config_touches_batch_mode?(raw_zfs_val, zfs_name)
    if raw_zfs_val
      parsed = parse_ssh_config(raw_zfs_val)
      return true if parsed.key?(KNOCKOUT_PREFIX) || parsed.keys.any? { |k| k.casecmp("BatchMode").zero? }
    end
    if config
      top = config.ssh_config
      return true if top.is_a?(Hash) && (top.key?(KNOCKOUT_PREFIX) || top.keys.any? { |k| k.casecmp("BatchMode").zero? })
      config.zfs_ssh_config_layers_for(zfs_name).each do |layer|
        return true if layer.key?(KNOCKOUT_PREFIX) || layer.keys.any? { |k| k.casecmp("BatchMode").zero? }
      end
    end
    false
  end
  private_class_method :ssh_config_touches_batch_mode?

  def self.config_row_active?(row)
    return true if row[:explicit]

    val = row[:value]
    !val.nil? && val != false && val != [] && val != {}
  end
  private_class_method :config_row_active?

  def self.format_config_table_value(val)
    case val
    when Array
      val.join(", ")
    when Hash
      val.map { |k, v| "#{k}=#{v}" }.join(", ")
    when nil
      ""
    else
      val.to_s
    end
  end
  private_class_method :format_config_table_value

  def self.toml_key(key)
    str = key.to_s
    /\A[A-Za-z0-9_-]+\z/.match?(str) ? str : JSON.generate(str)
  end
  private_class_method :toml_key

  def self.toml_value(val)
    case val
    when true, false
      val.to_s
    else
      JSON.generate(val)
    end
  end
  private_class_method :toml_value

  def self.merge_config_props(zfs_name, props)
    base = props || {}
    return base unless config && zfs_name && !zfs_name.empty?

    top_defaults = {}
    unless config.mbuffer.nil?
      top_defaults["zfsmgmt:mbuffer"] = config.mbuffer ? "true" : "false"
    end
    if config.mbuffer_size && !config.mbuffer_size.to_s.empty?
      top_defaults["zfsmgmt:mbuffer_size"] = config.mbuffer_size
    end
    unless config.hold.nil?
      top_defaults["zfsmgmt:hold"] = config.hold ? "true" : "false"
    end
    if config.hold_tag && !config.hold_tag.to_s.empty?
      top_defaults["zfsmgmt:hold_tag"] = config.hold_tag
    end

    merged = base.merge(top_defaults).merge(config.zfs_props_for(zfs_name))
    excludes = merge_excludes(base["zfsmgmt:excludes"], config.excludes, *config.zfs_excludes_layers_for(zfs_name), strip_knockouts: true)
    overrides = merge_overrides(base["zfsmgmt:overrides"], config.overrides, *config.zfs_overrides_layers_for(zfs_name), strip_knockouts: true)
    ssh_config = merge_ssh_config(base["zfsmgmt:ssh_config"], config.ssh_config, *config.zfs_ssh_config_layers_for(zfs_name), strip_knockouts: false)
    if excludes.empty?
      merged.delete("zfsmgmt:excludes")
    else
      merged["zfsmgmt:excludes"] = excludes
    end
    if overrides.empty?
      merged.delete("zfsmgmt:overrides")
    else
      merged["zfsmgmt:overrides"] = overrides
    end
    if ssh_config.empty?
      merged.delete("zfsmgmt:ssh_config")
    else
      merged["zfsmgmt:ssh_config"] = ssh_config
    end
    merged
  end

  class ZfsGetError < StandardError
  end

  class ZfsDatasetNotFoundError < ZfsGetError
  end

  def self.custom_properties
    [
      "policy",
      "manage",
      "strategy",
      "minage",
      "matchsnaps",
      "ignoresnaps",
      "prefersnaps",
      "snapshot",
      "snap_prefix",
      "snap_timestamp",
      "send",
      "remote",
      "destination",
      "recv",
      "source",
      "recv_state",
      "mbuffer",
      "mbuffer_size",
      "hold",
      "hold_tag",
      "excludes",
      "overrides",
      "ssh_config"
    ].map do |p|
      ["zfsmgmt", p].join(":")
    end
  end

  def self.timespec_to_seconds(spec)
    md = /^(\d+)([smhdw]?)/i.match(spec)
    unless md.length == 3
      raise "SpecParseError"
    end
    if md[2] && (md[2].length > 0)
      md[1].to_i * TIME_SPECS[md[2].downcase]
    else
      md[1].to_i
    end
  end

  def self.zfs_binary
    (global_options && (global_options[:zfs_binary] || global_options["zfs_binary"])) || "zfs"
  end

  def self.zfs_holds(snapshot, recursive: false, command_prefix: [])
    com = [zfs_binary, "holds", "-H"]
    com.push("-r") if recursive
    com.push(snapshot)
    full_com = (command_prefix.nil? || command_prefix.empty?) ? com : command_prefix + [sq(com.join(" "))]
    ZfsMgmt.logger.debug(full_com.join(" "))
    out = `#{full_com.join(" ")}`
    unless $?.success?
      errstr = "unable to retrieves holds for snapshot: #{snapshot}"
      ZfsMgmt.logger.error(errstr)
      raise errstr
    end
    a = []
    out.split("\n").each do |ln|
      tag = ln.split("\t")[1]
      a.push(tag) if tag && !a.include?(tag)
    end
    a
  end

  def self.zfs_hold(hold, snapshot, recursive: false, command_prefix: [])
    com = [zfs_binary, "hold"]
    com.push("-r") if recursive
    com.push(hold, snapshot)
    full_com = (command_prefix.nil? || command_prefix.empty?) ? com : command_prefix + [sq(com.join(" "))]
    status = system_com(full_com)
    ok = status.respond_to?(:success?) ? status.success? : (status != false && !$?.nil? && $?.success?)
    unless ok
      errstr = "unable to set hold: #{hold} for snapshot: #{snapshot}"
      ZfsMgmt.logger.error(errstr)
      raise errstr
    end
  end

  def self.zfs_release(hold, snapshot, recursive: false, command_prefix: [])
    com = [zfs_binary, "release"]
    com.push("-r") if recursive
    com.push(hold, snapshot)
    full_com = (command_prefix.nil? || command_prefix.empty?) ? com : command_prefix + [sq(com.join(" "))]
    status = system_com(full_com)
    ok = status.respond_to?(:success?) ? status.success? : (status != false && !$?.nil? && $?.success?)
    unless ok
      errstr = "unable to release hold: #{hold} for snapshot: #{snapshot}"
      ZfsMgmt.logger.error(errstr)
      raise errstr
    end
  end

  def self.run_zfs_read_command(com, zfs:, command_prefix: [])
    ZfsMgmt.logger.debug((command_prefix + com).join(" "))
    so, se, status = Open3.capture3((command_prefix + com).join(" "))
    if status.signaled?
      ZfsMgmt.logger.error("process was signalled \"#{com.join(" ")}\", termsig #{status.termsig}")
      raise ZfsGetError, "process was signalled \"#{com.join(" ")}\", termsig #{status.termsig}"
    end
    unless status.success?
      if se =~ /cannot open '.*': dataset does not exist/i || se =~ /dataset does not exist/i
        ZfsMgmt.logger.debug("dataset does not exist when running \"#{com.join(" ")}\", exit status #{status.exitstatus}")
        so.split("\n").each { |l| ZfsMgmt.logger.debug("stdout: #{l}") }
        se.split("\n").each { |l| ZfsMgmt.logger.debug("stderr: #{l}") }
        raise ZfsDatasetNotFoundError, "dataset does not exist: #{zfs}"
      end
      ZfsMgmt.logger.error("failed to execute \"#{com.join(" ")}\", exit status #{status.exitstatus}")
      so.split("\n").each { |l| ZfsMgmt.logger.debug("stdout: #{l}") }
      se.split("\n").each { |l| ZfsMgmt.logger.error("stderr: #{l}") }
      raise ZfsGetError, "failed to execute \"#{com.join(" ")}\", exit status #{status.exitstatus}"
    end
    so
  end

  def self.zfsget(properties: ["all"], types: ["filesystem", "volume"], zfs: "", command_prefix: [])
    results = {}
    com = [ZfsMgmt.global_options[:zfs_binary], "get", "-Hp", properties.join(","), "-t", types.join(","), zfs]
    so = run_zfs_read_command(com, zfs: zfs, command_prefix: command_prefix)
    so.split("\n").each do |line|
      params = line.split("\t")
      unless results.has_key?(params[0])
        results[params[0]] = {}
      end
      if params[2] != "-"
        results[params[0]][params[1]] = if PROPERTIES_XLATE.has_key?(params[1])
          PROPERTIES_XLATE[params[1]].call(params[2])
        else
          params[2]
        end
      end
      if params[3] != "-"
        results[params[0]]["#{params[1]}@source"] = params[3]
      end
    end
    results
  end

  def self.zfs_list_datasets(zfs:, types: ["filesystem", "volume"], recursive: true, command_prefix: [])
    results = {}
    com = [ZfsMgmt.global_options[:zfs_binary], "list", "-H", "-o", "name,type", "-t", types.join(",")]
    com.push("-r") if recursive
    com.push(zfs)
    so = run_zfs_read_command(com, zfs: zfs, command_prefix: command_prefix)
    so.split("\n").each do |line|
      next if line.strip.empty?

      name, type = line.split("\t", 2)
      results[name] = type if name && !name.empty?
    end
    results
  end

  def self.extract_inherited_props(source_name, raw_props)
    inherited = {}
    return inherited unless raw_props.is_a?(Hash)

    raw_props.each do |k, v|
      k_str = k.to_s
      next unless k_str.start_with?("zfsmgmt:")
      next if k_str.end_with?("@source")

      inherited[k_str] = v.respond_to?(:dup) ? v.dup : v
      src_key = "#{k_str}@source"
      src_val = raw_props[src_key]
      inherited[src_key] = (src_val == "local" || src_val.nil?) ? "inherited from #{source_name}" : src_val
    end
    inherited
  end

  def self.inherited_local_props_for(dataset_name, local_datasets, fallback_zfs = nil)
    parts = dataset_name.to_s.split("/")
    (parts.length - 1).downto(1) do |len|
      ancestor = parts[0...len].join("/")
      next unless local_datasets&.key?(ancestor)

      return extract_inherited_props(ancestor, local_datasets[ancestor])
    end
    fallback_zfs ? fallback_zfs.inherited_zfs_props : {}
  end

  def self.local_epoch_to_datetime(e)
    Time.at(e).to_datetime
  end

  def self.find_saved_reason(saved, snap)
    results = {}
    DATE_PATTERNS.each do |d, dk|
      if saved.has_key?(d)
        saved[d].each do |k, s|
          if snap == s
            results[d] = k
            break
          end
        end
      end
    end
    [results["hourly"], results["daily"], results["weekly"], results["monthly"], results["yearly"]]
  end

  def self.snapshot_destroy_policy(zfs, props = nil, snaps = nil)
    if zfs.is_a?(ZfsMgmt::Zfs)
      zfs_obj = zfs
      snaps ||= zfs_obj.snapshots
    else
      zfs_obj = build_zfs_from_props(zfs, props)
    end

    minage = 0
    if zfs_obj.minage
      minage = timespec_to_seconds(zfs_obj.minage)
    end
    strategy = "oldest"
    if zfs_obj.strategy == "youngest"
      strategy = "youngest"
    end
    sorted = snaps.keys.sort { |a, b| snaps[b]["creation"] <=> snaps[a]["creation"] }

    counters = policy_parser(zfs_obj.policy)
    ZfsMgmt.logger.debug(counters)
    saved = {}

    # set the counters variable to track the number of saved daily/hourly/etc. snapshots
    DATE_PATTERNS.each do |d, p|
      saved[d] = {}
    end

    sorted.each do |snap_name|
      if zfs_obj.ignoresnaps && /#{zfs_obj.ignoresnaps}/ =~ snap_name.split("@")[1]
        ZfsMgmt.logger.debug("skipping #{snap_name} because it matches ignoresnaps pattern: #{zfs_obj.ignoresnaps}")
        next
      end
      if zfs_obj.matchsnaps && /#{zfs_obj.matchsnaps}/ !~ snap_name.split("@")[1]
        ZfsMgmt.logger.debug("skipping #{snap_name} because it does not match matchsnaps pattern: #{zfs_obj.matchsnaps}")
        next
      end
      snaptime = local_epoch_to_datetime(snaps[snap_name]["creation"])
      DATE_PATTERNS.each do |d, p|
        pat = snaptime.strftime(p)
        if saved[d].has_key?(pat)
          if zfs_obj.prefersnaps && /#{zfs_obj.prefersnaps}/ !~ saved[d][pat].split("@")[1] && /#{zfs_obj.prefersnaps}/ =~ snap_name.split("@")[1]
            ZfsMgmt.logger.debug("updating the saved snapshot, we prefer this one: \"#{pat}\" to #{snap_name} at #{snaptime}")
            saved[d][pat] = snap_name
          elsif (strategy == "oldest") && (!zfs_obj.prefersnaps || /#{zfs_obj.prefersnaps}/ =~ snap_name.split("@")[1])
            # update the existing current save snapshot for this timeframe
            ZfsMgmt.logger.debug("updating the saved snapshot for \"#{pat}\" to #{snap_name} at #{snaptime}")
            saved[d][pat] = snap_name
          else
            ZfsMgmt.logger.debug("not updating the saved snapshot for \"#{pat}\" to #{snap_name} at #{snaptime}, we have a younger snap")
          end
        elsif counters[d] > 0
          # new pattern, and we want to save more snaps of this type
          ZfsMgmt.logger.debug("new pattern \"#{pat}\" n#{counters[d]} #{d} snapshot, saving #{snap_name} at #{snaptime}")
          counters[d] -= 1
          saved[d][pat] = snap_name
        end
      end
    end

    # create a list of unique saved snap shots
    saved_snaps = []
    saved.each do |d, saved|
      saved_snaps += saved.values
    end
    saved_snaps = saved_snaps.sort.uniq

    # delete everything not in the list of saved snapshots
    deleteme = sorted - saved_snaps
    deleteme = deleteme.select { |snap|
      if zfs_obj.ignoresnaps && /#{zfs_obj.ignoresnaps}/ =~ snap.split("@")[1]
        ZfsMgmt.logger.debug("skipping #{snap} because it matches ignoresnaps pattern: #{zfs_obj.ignoresnaps}")
        false
      elsif (minage > 0) && (Time.at(snaps[snap]["creation"] + minage) > Time.now)
        ZfsMgmt.logger.debug("skipping due to minage: #{snap} #{local_epoch_to_datetime(snaps[snap]["creation"]).strftime("%F %T")}")
        false
      elsif snap == sorted[0] # the very newest snap
        ZfsMgmt.logger.debug("skipping due to newest: #{snap} #{local_epoch_to_datetime(snaps[snap]["creation"]).strftime("%F %T")}")
        false
      else
        true
      end
    }
    [saved, saved_snaps, deleteme]
  end

  def self.dataset_matches_property_match?(zfs, merged_props, property_match)
    property_match.each do |k, v|
      matched = if k.to_s.start_with?("zfsmgmt:")
        key_comp?(merged_props, k, v)
      else
        attr_name = case k.to_sym
        when :send then :send_enabled
        when :recv then :recv_enabled
        else k.to_sym
        end
        match_value?(zfs.public_send(attr_name), v)
      end
      return false unless matched
    end
    true
  end

  def self.zfs_managed_list(filter: ".+", properties: ["all"], property_match: {manage: true}, include_config_only: false, local_datasets: nil)
    zfss = []
    seen = {}
    datasets = local_datasets.nil? ? zfsget(properties: properties) : local_datasets
    datasets.each do |zfs_name, props|
      seen[zfs_name] = true
      next unless match_filter?(zfs_name, filter)

      merged_props = merge_config_props(zfs_name, props)
      zfs = ZfsMgmt::Zfs.from_zfs_props(zfs_name, merged_props, config_merged: !config.nil?, raw_zfs_props: props)
      next unless dataset_matches_property_match?(zfs, merged_props, property_match)

      zfss.push(zfs)
    end
    if include_config_only && config && config.zfs.is_a?(Hash)
      config.zfs.each_key do |zfs_name|
        next if seen[zfs_name]
        next unless match_filter?(zfs_name, filter)

        merged_props = merge_config_props(zfs_name, {})
        zfs = ZfsMgmt::Zfs.from_zfs_props(zfs_name, merged_props, config_merged: true, raw_zfs_props: {})
        next unless dataset_matches_property_match?(zfs, merged_props, property_match)

        zfss.push(zfs)
      end
    end
    zfss
  end

  def self.snapshot_policy(filter: ".+", show_destroy: false)
    zfs_managed_list(filter: filter).each do |zfs|
      unless zfs.policy
        ZfsMgmt.logger.error("zfs_mgmt is configured to manage #{zfs.name}, but there is no policy configuration in zfsmgmt:policy, skipping")
        next # zfs
      end

      snaps = zfs.snapshots
      if snaps.empty?
        ZfsMgmt.logger.debug("not processing #{zfs.name} as there are no snapshots")
        next
      end

      begin
        # call the function that decides who to save and who to delete
        (saved, saved_snaps, deleteme) = snapshot_destroy_policy(zfs)
      rescue ArgumentError
        ZfsMgmt.logger.error("zfs_mgmt is configured to manage #{zfs.name}, but there is no valid policy configuration, skipping")
        next
      end

      snaps_to_show = show_destroy ? (saved_snaps + deleteme).uniq : saved_snaps

      if snaps_to_show.length == 0
        ZfsMgmt.logger.info("no snapshots marked as saved by policy for #{zfs.name}")
        next
      end
      # print a table of saved snapshots with the reasons it is being saved
      table = Text::Table.new
      table.head = [zfs.name, "creation", "hourly", "daily", "weekly", "monthly", "yearly"]
      table.rows = []
      snaps_to_show.sort { |a, b| snaps[b]["creation"] <=> snaps[a]["creation"] }.each do |snap|
        table.rows << [snap.split("@")[1], local_epoch_to_datetime(snaps[snap]["creation"])] + find_saved_reason(saved, snap)
      end
      print table
    end
  end

  def self.snapshot_destroy(noop: false, verbose: false, filter: ".+")
    zfs_managed_list(filter: filter).each do |zfs|
      unless zfs.policy
        ZfsMgmt.logger.error("zfs_mgmt is configured to manage #{zfs.name}, but there is no policy configuration in zfsmgmt:policy, skipping")
        next # zfs
      end

      snaps = zfs.snapshots
      if snaps.empty?
        ZfsMgmt.logger.debug("not processing #{zfs.name} as there are no snapshots")
        next
      end

      begin
        # call the function that decides who to save and who to delete
        (_, _, deleteme) = snapshot_destroy_policy(zfs)
      rescue ArgumentError
        ZfsMgmt.logger.error("zfs_mgmt is configured to manage #{zfs.name}, but there is no valid policy configuration, skipping")
        next
      end

      ZfsMgmt.logger.info("deleting #{deleteme.length} snapshots for #{zfs.name}")
      deleteme.reverse! # oldest first for removal
      deleteme.each do |snap_name|
        ZfsMgmt.logger.debug("delete: #{snap_name} #{local_epoch_to_datetime(snaps[snap_name]["creation"]).strftime("%F %T")}")
      end

      com_base = [ZfsMgmt.global_options[:zfs_binary], "destroy"]
      com_base.push("-d") if deleteme.length > 0 # why?
      com_base.push("-n") if noop
      com_base.push("-v") if verbose
      while deleteme.length > 0
        (0..(deleteme.length - 1)).each do |i|
          max = deleteme.length - 1 - i
          ZfsMgmt.logger.debug("attempting to remove snaps 0 through #{max} out of #{deleteme.length} snapshots")
          bigarg = "#{zfs.name}@#{deleteme[0..max].map { |s| s.split("@")[1] }.join(",")}"
          com = com_base + [bigarg]
          ZfsMgmt.logger.debug("size of bigarg: #{bigarg.length} size of com: #{com.length}")
          if (bigarg.length >= 131072) || (com.length >= (2097152 - 10000))
            next
          end
          deleteme -= deleteme[0..max]
          system_com(com) # pass -n, always run the command though
          break
        end
      end
    end
  end

  # parse a policy string into a hash of integers
  def self.policy_parser(str)
    res = {}
    DATE_PATTERNS.keys.each do |tf|
      res[tf] = 0
    end
    p = str.scan(/\d+[#{TIME_PATTERN_MAP.keys.join("")}]/i)
    unless p.length > 0
      raise ArgumentError.new("unable to parse the policy configuration #{str}")
    end
    p.each do |pi|
      scn = /(\d+)([#{TIME_PATTERN_MAP.keys.join("")}])/i.match(pi)
      res[TIME_PATTERN_MAP[scn[2].downcase]] = scn[1].to_i
    end
    res
  end

  # snapshot all filesystems configured for snapshotting
  def self.snapshot_create(noop: false, filter: ".+")
    dt = DateTime.now
    zfs_managed_list(filter: filter, property_match: {snapshot: true}).each do |zfs|
      next unless zfs.snapshot

      prefix = zfs.snap_prefix || "zfsmgmt"
      ts = zfs.snap_timestamp || "%FT%T%z"
      com = [global_options["zfs_binary"] || global_options[:zfs_binary], "snapshot"]
      com.push("-r") if zfs.snapshot_recursive
      com.push("#{zfs.name}@#{[prefix, dt.strftime(ts)].join("-")}")
      system_com(com, noop)
    end
  end

  def self.system_com(com, noop = false)
    comstr = com.join(" ")
    ZfsMgmt.logger.info(comstr)
    unless noop
      system(comstr)
      unless $?.success?
        ZfsMgmt.logger.error("command failed: #{$?.exitstatus}")
      end
      $?
    end
  end

  def self.zfs_send(options, zfs, props = nil, snaps = nil)
    if zfs.is_a?(ZfsMgmt::Zfs)
      zfs_obj = zfs
      snaps ||= zfs_obj.snapshots
    else
      zfs_obj = build_zfs_from_props(zfs, props)
    end
    zfs_name = zfs_obj.name
    sorted = snaps.keys.sort { |a, b| snaps[a]["creation"] <=> snaps[b]["creation"] }
    discard_first = recv_discard_first?(options, zfs_obj)
    entries = zfs_obj.destination_entries
    if entries.empty?
      ZfsMgmt.logger.error("fatal error: unable to determine destination path for #{zfs_name}")
      exit(1)
    end
    opt_remote = options.key?(:remote) ? options[:remote] : options["remote"]
    opt_remote = nil if opt_remote.respond_to?(:empty?) && opt_remote.empty?
    warn_deprecated_remote("CLI --remote") if opt_remote

    entries.each do |entry|
      zfs_send_to_destination(options, zfs_obj, snaps, sorted, entry, discard_first: discard_first, opt_remote: opt_remote)
    end
  end

  def self.zfs_send_to_destination(options, zfs_obj, snaps, _sorted, entry, discard_first:, opt_remote:)
    zfs_name = zfs_obj.name
    raw_destination = discard_first ? zfs_obj.discard_first_for(entry[:base]) : entry[:resolved]
    raw_recv_target = discard_first ? entry[:base] : raw_destination
    _, destination_path = parse_destination(raw_destination)
    _, recv_target = parse_destination(raw_recv_target)
    if destination_path.nil? || destination_path.empty?
      ZfsMgmt.logger.error("fatal error: unable to determine destination path for #{zfs_name}")
      return
    end
    entry_remote = entry[:explicit_remote] || opt_remote || zfs_obj.remote
    entry_remote = nil if entry_remote.respond_to?(:empty?) && entry_remote.empty?
    cmd_prefix = entry_remote ? ssh_command_prefix(entry_remote, resolve_ssh_config(zfs_obj)) : []
    state_destination = format_destination(entry_remote, destination_path)

    zfs_transfer(options,
      zfs_obj,
      send_dataset: zfs_name,
      send_snaps: snaps,
      recv_dataset: destination_path,
      recv_target: recv_target,
      send_prefix: [],
      recv_prefix: cmd_prefix,
      state_source: zfs_name,
      state_destination: state_destination,
      operation: nil)
  end

  def self.zfs_recv(options, zfs, props = nil, source_snaps = nil)
    zfs_obj = if zfs.is_a?(ZfsMgmt::Zfs)
      zfs
    else
      build_zfs_from_props(zfs, props)
    end
    zfs_name = zfs_obj.name
    if zfs_obj.source.nil? || zfs_obj.source.to_s.empty?
      ZfsMgmt.logger.error("fatal error: unable to determine source path for #{zfs_name}")
      return
    end
    source_remote, source_path = parse_destination(zfs_obj.source)
    if source_path.nil? || source_path.empty?
      ZfsMgmt.logger.error("fatal error: unable to determine source path for #{zfs_name}")
      return
    end
    send_prefix = source_remote ? ssh_command_prefix(source_remote, resolve_ssh_config(zfs_obj)) : []
    state_source = format_destination(source_remote, source_path)

    if source_snaps.nil?
      begin
        source_snaps = zfsget(zfs: source_path,
          types: ["snapshot"],
          command_prefix: send_prefix,
          properties: ["creation", "userrefs"])
      rescue ZfsGetError
        ZfsMgmt.logger.error("unable to get source snapshot information for #{source_path}")
        return
      end
    end
    if source_snaps.nil? || source_snaps.empty?
      ZfsMgmt.logger.debug("not processing #{zfs_name} as there are no source snapshots")
      return
    end

    discard_first = recv_discard_first?(options, zfs_obj)
    recv_target = zfs_name
    if discard_first && source_path.include?("/")
      stripped = source_path.split("/", 2).last
      if stripped && !stripped.empty? && zfs_name.end_with?("/#{stripped}")
        recv_target = zfs_name[0..-(stripped.length + 2)]
      end
    end

    zfs_transfer(options,
      zfs_obj,
      send_dataset: source_path,
      send_snaps: source_snaps,
      recv_dataset: zfs_name,
      recv_target: recv_target,
      send_prefix: send_prefix,
      recv_prefix: [],
      state_source: state_source,
      state_destination: zfs_name,
      operation: "recv")
  end

  def self.hold_enabled?(options, props = nil)
    opts = options || {}
    ["hold", :hold].each do |k|
      return opts[k] if key_comp?(opts, k, [true, false])
    end
    if props.is_a?(ZfsMgmt::Zfs)
      return props.hold if props.config_merged?
      if config
        cfg_props = config.zfs_props_for(props.name)
        return prop_on?(cfg_props["zfsmgmt:hold"]) if cfg_props.key?("zfsmgmt:hold")
        return config.hold unless config.hold.nil?
      end
      return props.hold == true
    end
    if config && !config.hold.nil?
      return config.hold
    end
    return true if props.is_a?(Hash) && key_comp?(props, "zfsmgmt:hold", method(:prop_on?))

    false
  end

  def self.resolve_hold_tag(options, props = nil)
    opts = options || {}
    ["hold_tag", :hold_tag].each do |k|
      val = opts[k]
      return val if val && !val.to_s.empty?
    end
    if props.is_a?(ZfsMgmt::Zfs)
      if props.config_merged?
        return (props.hold_tag && !props.hold_tag.to_s.empty?) ? props.hold_tag : DEFAULT_HOLD_TAG
      end
      if config
        cfg_props = config.zfs_props_for(props.name)
        return cfg_props["zfsmgmt:hold_tag"] if cfg_props.key?("zfsmgmt:hold_tag") && !cfg_props["zfsmgmt:hold_tag"].to_s.empty?
        return config.hold_tag if config.hold_tag && !config.hold_tag.to_s.empty?
      end
      return (props.hold_tag && !props.hold_tag.to_s.empty?) ? props.hold_tag : DEFAULT_HOLD_TAG
    end
    if config&.hold_tag && !config.hold_tag.to_s.empty?
      return config.hold_tag
    end
    if props.is_a?(Hash) && props["zfsmgmt:hold_tag"] && !props["zfsmgmt:hold_tag"].to_s.empty?
      return props["zfsmgmt:hold_tag"]
    end

    DEFAULT_HOLD_TAG
  end

  def self.local_hostname
    Socket.gethostname
  end

  def self.effective_hold_tag(base_tag, operation:, state_destination:, recv_dataset:)
    op = (operation == "recv") ? "recv" : "send"
    host = if op == "recv"
      local_hostname
    else
      remote, = parse_destination(state_destination)
      (remote && !remote.empty?) ? remote.split("@", 2).last : "local"
    end
    raw_tag = "#{base_tag}:#{op}:#{host}:#{recv_dataset}"
    sanitized = raw_tag.gsub(/[^A-Za-z0-9._:\/-]/, "_")
    return sanitized if sanitized.bytesize <= MAX_HOLD_TAG_LENGTH

    digest = Digest::SHA256.hexdigest(sanitized)[0, 16]
    "#{sanitized.byteslice(0, MAX_HOLD_TAG_LENGTH - 17)}-#{digest}"
  end

  def self.send_replicate?(options, zfs_obj)
    opts = options || {}
    ["replicate", :replicate].each do |k|
      return opts[k] if key_comp?(opts, k, [true, false])
    end
    zfs_obj.send_replicate == true
  end

  def self.send_holds?(options, zfs_obj)
    opts = options || {}
    ["holds", :holds].each do |k|
      return opts[k] if key_comp?(opts, k, [true, false])
    end
    zfs_obj.send_holds == true
  end

  def self.transfer_noop?(options, zfs_obj)
    opts = options || {}
    ["noop", :noop].each do |k|
      return opts[k] if key_comp?(opts, k, [true, false])
    end
    zfs_obj.recv_noop == true
  end

  def self.ensure_snapshot_hold(hold_tag, snapshot, snap_info: nil, recursive: false, command_prefix: [])
    unless snap_info.is_a?(Hash) && snap_info.key?("userrefs") && snap_info["userrefs"].to_i == 0
      existing_holds = zfs_holds(snapshot, recursive: recursive, command_prefix: command_prefix)
      return [true, false] if existing_holds.include?(hold_tag)
    end

    zfs_hold(hold_tag, snapshot, recursive: recursive, command_prefix: command_prefix)
    if snap_info.is_a?(Hash) && !snap_info.frozen?
      snap_info["userrefs"] = snap_info["userrefs"].to_i + 1
    end
    [true, true]
  rescue => e
    ZfsMgmt.logger.error("unable to ensure hold #{hold_tag} on #{snapshot}: #{e.message}")
    [false, false]
  end

  def self.safe_zfs_release(hold_tag, snapshot, snap_info: nil, recursive: false, command_prefix: [])
    zfs_release(hold_tag, snapshot, recursive: recursive, command_prefix: command_prefix)
    if snap_info.is_a?(Hash) && !snap_info.frozen? && snap_info.key?("userrefs")
      snap_info["userrefs"] = [snap_info["userrefs"].to_i - 1, 0].max
    end
    true
  rescue => e
    ZfsMgmt.logger.error("unable to release hold #{hold_tag} on #{snapshot}: #{e.message}")
    false
  end

  def self.release_stale_holds(hold_tag, snaps, keep_snapshot:, recursive: false, command_prefix: [])
    return unless snaps.is_a?(Hash)

    snaps.each do |snap, info|
      next if snap == keep_snapshot
      next if info.is_a?(Hash) && info.key?("userrefs") && info["userrefs"].to_i == 0

      begin
        holds = zfs_holds(snap, recursive: recursive, command_prefix: command_prefix)
      rescue => e
        ZfsMgmt.logger.error("unable to inspect holds on #{snap}: #{e.message}")
        next
      end
      next unless holds.include?(hold_tag)

      safe_zfs_release(hold_tag, snap, snap_info: info, recursive: recursive, command_prefix: command_prefix)
    end
  end

  def self.reconcile_synced_holds(hold_tag, send_snap:, recv_snap:, send_snaps:, recv_snaps:, recursive:, send_prefix:, recv_prefix:)
    send_ok, = ensure_snapshot_hold(hold_tag, send_snap, snap_info: send_snaps[send_snap], recursive: recursive, command_prefix: send_prefix)
    return unless send_ok

    recv_ok, = ensure_snapshot_hold(hold_tag, recv_snap, snap_info: recv_snaps[recv_snap], recursive: recursive, command_prefix: recv_prefix)
    return unless recv_ok

    release_stale_holds(hold_tag, send_snaps, keep_snapshot: send_snap, recursive: recursive, command_prefix: send_prefix)
    release_stale_holds(hold_tag, recv_snaps, keep_snapshot: recv_snap, recursive: recursive, command_prefix: recv_prefix)
  end

  def self.zfs_transfer(options, zfs_obj, send_dataset:, send_snaps:, recv_dataset:, recv_target:, state_source:, state_destination:, send_prefix: [], recv_prefix: [], operation: nil)
    sorted = send_snaps.keys.sort { |a, b| send_snaps[a]["creation"] <=> send_snaps[b]["creation"] }
    local_recv_only = operation == "recv" && recv_prefix.empty?
    if hold_enabled?(options, zfs_obj) && send_holds?(options, zfs_obj)
      ZfsMgmt.logger.error("#{send_dataset}: hold and send_holds cannot both be enabled, skipping")
      return
    end
    manage_holds = hold_enabled?(options, zfs_obj) && !transfer_noop?(options, zfs_obj)
    base_hold_tag = resolve_hold_tag(options, zfs_obj)
    hold_tag = effective_hold_tag(base_hold_tag, operation: operation, state_destination: state_destination, recv_dataset: recv_dataset)
    replicating = send_replicate?(options, zfs_obj)
    holds_reconciled_for_newest = false

    # does the receiving zfs already exist?
    recv_zfs_state = ""
    begin
      recv_zfs = zfsget(zfs: recv_dataset,
        command_prefix: recv_prefix)
    rescue ZfsDatasetNotFoundError
      ZfsMgmt.logger.debug("recv filesystem doesn't exist: #{recv_dataset}")
      recv_zfs_state = "missing"
    rescue ZfsGetError
      ZfsMgmt.logger.error(local_recv_only ? "unable to check local filesystem #{recv_dataset}" : "unable to check remote filesystem #{recv_dataset}")
      return
    else
      if zfs_obj.type.nil? && recv_zfs[recv_dataset] && %w[filesystem volume].include?(recv_zfs[recv_dataset]["type"])
        zfs_obj.type = recv_zfs[recv_dataset]["type"]
      end
      recv_zfs_state = if recv_zfs[recv_dataset].has_key?("receive_resume_token")
        recv_zfs[recv_dataset]["receive_resume_token"]
      else
        "present"
      end
    end

    if recv_zfs_state == "missing"
      # the zfs does not exist, send initial (oldest?) snapshot
      source = sorted[0]
      if (options[:initial_snapshot] == "newest") || replicating
        source = sorted[-1]
      end
      placed_send_hold = false
      if manage_holds
        send_ok, placed_send_hold = ensure_snapshot_hold(hold_tag, source, snap_info: send_snaps[source], recursive: replicating, command_prefix: send_prefix)
        return unless send_ok
      end
      raw_send_cmd = zfs_send_args(options, zfs_obj, [], source)
      com = build_transfer_command(options, zfs_obj, raw_send_cmd: raw_send_cmd, recv_target: recv_target, send_prefix: send_prefix, recv_prefix: recv_prefix)
      status = system_com(com)
      record_send_state(state_source, status, destination: state_destination, operation: operation) unless options[:noop]
      unless status&.success?
        if manage_holds && placed_send_hold
          safe_zfs_release(hold_tag, source, snap_info: send_snaps[source], recursive: replicating, command_prefix: send_prefix)
        end
        return
      end
      if manage_holds
        recv_source = source.sub(/\A#{Regexp.escape(send_dataset)}@/, "#{recv_dataset}@")
        recv_ok, = ensure_snapshot_hold(hold_tag, recv_source, snap_info: nil, recursive: replicating, command_prefix: recv_prefix)
        if recv_ok
          release_stale_holds(hold_tag, send_snaps, keep_snapshot: source, recursive: replicating, command_prefix: send_prefix)
          holds_reconciled_for_newest = (source == sorted[-1])
        end
      end

    elsif recv_zfs_state != "present"
      # should be resumable!
      raw_send_cmd = zfs_send_resume_args(options, recv_zfs_state)
      com = build_transfer_command(options, zfs_obj, raw_send_cmd: raw_send_cmd, recv_target: recv_target, send_prefix: send_prefix, recv_prefix: recv_prefix)
      status = system_com(com)
      record_send_state(state_source, status, destination: state_destination, operation: operation) unless options[:noop]
      unless status&.success?
        return
      end
    end

    # the zfs already exists, so update with incremental
    begin
      recv_snaps = zfsget(zfs: recv_dataset,
        types: ["snapshot"],
        command_prefix: recv_prefix,
        properties: ["creation", "userrefs"])
    rescue ZfsGetError
      ZfsMgmt.logger.error(local_recv_only ? "unable to get local snapshot information for #{recv_dataset}" : "unable to get remote snapshot information for #{recv_dataset}")
      return
    end
    unless recv_snaps && (recv_snaps.keys.length > 0)
      ZfsMgmt.logger.error("receiving filesystem has NO snapshots, it must be destroyed: #{recv_dataset}")
      return
    end
    newest_on_recv = sorted[-1].sub(/\A#{Regexp.escape(send_dataset)}@/, "#{recv_dataset}@")
    if recv_snaps.has_key?(newest_on_recv)
      if operation == "recv"
        ZfsMgmt.logger.info("the most recent source snapshot (#{sorted[-1]}) already exists on the receiving side (#{newest_on_recv})")
      else
        ZfsMgmt.logger.info("the most recent local snapshot (#{sorted[-1]}) already exists on the remote side (#{newest_on_recv})")
      end
      if manage_holds && !holds_reconciled_for_newest
        reconcile_synced_holds(hold_tag,
          send_snap: sorted[-1],
          recv_snap: newest_on_recv,
          send_snaps: send_snaps,
          recv_snaps: recv_snaps,
          recursive: replicating,
          send_prefix: send_prefix,
          recv_prefix: recv_prefix)
      end
      return
    end
    common_rsnap = nil
    recv_snaps.sort_by { |_k, v| -v["creation"] }.each do |rsnap, _v|
      # newest common snapshot first
      matching_send_snap = rsnap.sub(/\A#{Regexp.escape(recv_dataset)}@/, "#{send_dataset}@")
      if send_snaps.has_key?(matching_send_snap)
        common_rsnap = rsnap
        break
      end
      ZfsMgmt.logger.debug("skipping #{local_recv_only ? "local" : "remote"} snapshot #{rsnap} because the same snapshot doesn't exist on sending side #{matching_send_snap}")
    end

    unless common_rsnap
      ZfsMgmt.logger.error("receiving filesystem has no snapshots that still exists on the sending side, it must be destroyed: #{recv_dataset}")
      return
    end

    ZfsMgmt.logger.debug("process #{common_rsnap} to #{sorted[-1]}")
    i_opt = "-i"
    # allow the command line option for intermediary to override the property
    if key_comp?(options, "intermediary", [true, false])
      i_opt = "-I" if key_comp?(options, "intermediary", true)
    elsif zfs_obj.send_intermediary
      i_opt = "-I"
    end

    target_send_snap = sorted[-1]
    placed_send_hold = false
    if manage_holds
      send_ok, placed_send_hold = ensure_snapshot_hold(hold_tag, target_send_snap, snap_info: send_snaps[target_send_snap], recursive: replicating, command_prefix: send_prefix)
      return unless send_ok
    end

    raw_send_cmd = zfs_send_args(options, zfs_obj, [i_opt, dq("@" + common_rsnap.split("@")[1])], target_send_snap)
    com = build_transfer_command(options, zfs_obj, raw_send_cmd: raw_send_cmd, recv_target: recv_target, send_prefix: send_prefix, recv_prefix: recv_prefix)
    status = system_com(com)
    record_send_state(state_source, status, destination: state_destination, operation: operation) unless options[:noop]
    if status&.success?
      if manage_holds
        recv_ok, = ensure_snapshot_hold(hold_tag, newest_on_recv, snap_info: nil, recursive: replicating, command_prefix: recv_prefix)
        if recv_ok
          release_stale_holds(hold_tag, send_snaps, keep_snapshot: target_send_snap, recursive: replicating, command_prefix: send_prefix)
          release_stale_holds(hold_tag, recv_snaps, keep_snapshot: newest_on_recv, recursive: replicating, command_prefix: recv_prefix)
        end
      end
    elsif manage_holds && placed_send_hold
      safe_zfs_release(hold_tag, target_send_snap, snap_info: send_snaps[target_send_snap], recursive: replicating, command_prefix: send_prefix)
    end
  end

  def self.mbuffer_enabled?(options, props = nil)
    opts = options || {}
    ["mbuffer", :mbuffer].each do |k|
      return opts[k] if key_comp?(opts, k, [true, false])
    end
    if props.is_a?(ZfsMgmt::Zfs)
      return props.mbuffer if props.config_merged?
      if config
        cfg_props = config.zfs_props_for(props.name)
        return !prop_off?(cfg_props["zfsmgmt:mbuffer"]) if cfg_props.key?("zfsmgmt:mbuffer")
        return config.mbuffer unless config.mbuffer.nil?
      end
      return props.mbuffer
    end
    if config && !config.mbuffer.nil?
      return config.mbuffer
    end
    return false if props.is_a?(Hash) && key_comp?(props, "zfsmgmt:mbuffer", method(:prop_off?))
    true
  end

  def self.resolve_mbuffer_size(options, props = nil)
    opts = options || {}
    ["mbuffer_size", :mbuffer_size].each do |k|
      val = opts[k]
      return val if val && !val.to_s.empty?
    end
    if props.is_a?(ZfsMgmt::Zfs)
      return props.mbuffer_size if props.config_merged?
      if config
        cfg_props = config.zfs_props_for(props.name)
        return cfg_props["zfsmgmt:mbuffer_size"] if cfg_props.key?("zfsmgmt:mbuffer_size") && !cfg_props["zfsmgmt:mbuffer_size"].to_s.empty?
        return config.mbuffer_size if config.mbuffer_size && !config.mbuffer_size.to_s.empty?
      end
      return props.mbuffer_size
    end
    if config&.mbuffer_size && !config.mbuffer_size.to_s.empty?
      return config.mbuffer_size
    end
    return props["zfsmgmt:mbuffer_size"] if props.is_a?(Hash) && props["zfsmgmt:mbuffer_size"] && !props["zfsmgmt:mbuffer_size"].to_s.empty?
    nil
  end

  def self.mbuffer_verbose?(options, side: :recv, remote: false)
    opts = options || {}
    verbose = opts.key?(:verbose) ? opts[:verbose] : opts["verbose"]
    case verbose
    when "mbuffer"
      remote ? side == :recv : true
    when "mbuffer_send"
      side == :send
    when "mbuffer_recv"
      side == :recv
    else
      false
    end
  end

  def self.mbuffer_command(options, props = nil, side: :recv, remote: false)
    opts = options || {}
    mbuffer_bin = (ZfsMgmt.global_options && (ZfsMgmt.global_options[:mbuffer_binary] || ZfsMgmt.global_options["mbuffer_binary"])) || "mbuffer"
    mbuffer_command = [mbuffer_bin]
    mbuffer_command.push("-q") unless mbuffer_verbose?(opts, side: side, remote: remote)
    size = resolve_mbuffer_size(opts, props)
    mbuffer_command.push("-m", size) if size && !size.to_s.empty?
    mbuffer_command.push("|")
    mbuffer_command
  end

  def self.zfs_send_args(options, props, extra_opts, target)
    zfs_obj = props.is_a?(ZfsMgmt::Zfs) ? props : ZfsMgmt::Zfs.from_zfs_props("", props)
    cmd = [ZfsMgmt.global_options[:zfs_binary], "send"]
    cmd.push("-v", "-P") if key_comp?(options, "verbose", "send")
    send_opts = {
      "backup" => "-b",
      "compressed" => "-c",
      "embed" => "-e",
      "holds" => "-h",
      "large_block" => "-L",
      "props" => "-p",
      "raw" => "-w",
      "replicate" => "-R"
    }
    send_opts.each do |p, o|
      # allow the command line options to override the properties value
      if key_comp?(options, p, [true, false])
        cmd.push(o) if key_comp?(options, p, true)
      elsif zfs_obj.public_send("send_#{p}")
        cmd.push(o)
      end
    end
    cmd + extra_opts + [dq(target)]
  end

  def self.zfs_send_resume_args(options, resume_token)
    cmd = [ZfsMgmt.global_options[:zfs_binary], "send", "-t", resume_token]
    cmd.push("-v", "-P") if key_comp?(options, "verbose", "send")
    cmd
  end

  def self.wrap_remote_send_command(raw_send_cmd, options, zfs_obj, command_prefix)
    remote_cmd = raw_send_cmd.dup
    if mbuffer_enabled?(options, zfs_obj)
      remote_cmd << "|"
      remote_cmd += mbuffer_command(options, zfs_obj, side: :send, remote: true)[0...-1]
    end
    command_prefix + [sq(remote_cmd.join(" ")), "|"]
  end

  def self.zfs_send_com(options, props, extra_opts, target, command_prefix: [])
    zfs_obj = props.is_a?(ZfsMgmt::Zfs) ? props : ZfsMgmt::Zfs.from_zfs_props("", props)
    raw = zfs_send_args(options, zfs_obj, extra_opts, target)
    return raw + ["|"] if command_prefix.nil? || command_prefix.empty?

    wrap_remote_send_command(raw, options, zfs_obj, command_prefix)
  end

  def self.build_transfer_command(options, zfs_obj, raw_send_cmd:, recv_target:, send_prefix: [], recv_prefix: [])
    send_is_remote = !send_prefix.empty?
    recv_is_remote = !recv_prefix.empty?
    is_remote = send_is_remote || recv_is_remote
    use_mbuffer = mbuffer_enabled?(options, zfs_obj)

    estimate = zfs_send_estimate(raw_send_cmd + ["|"], command_prefix: send_prefix) if options[:verbose] == "pv"

    com = []
    if send_is_remote
      com += wrap_remote_send_command(raw_send_cmd, options, zfs_obj, send_prefix)
    else
      com += raw_send_cmd + ["|"]
      com += mbuffer_command(options, zfs_obj, side: :send, remote: is_remote) if use_mbuffer
    end
    if send_is_remote && !recv_is_remote && use_mbuffer
      com += mbuffer_command(options, zfs_obj, side: :recv, remote: true)
    end
    com += pv_command(options, estimate) if options[:verbose] == "pv"
    com += zfs_recv_com(options, [], zfs_obj, recv_target, warn_deprecated: false, command_prefix: recv_prefix)
    com
  end

  def self.prop_off?(v)
    ["false", "off"].include?(v)
  end

  def self.recv_state_enabled?(options, props)
    ["state", :state, "recv_state", :recv_state].each do |k|
      return options[k] if key_comp?(options, k, [true, false])
    end
    return props.recv_state if props.is_a?(ZfsMgmt::Zfs)
    return false if key_comp?(props, "zfsmgmt:recv_state", method(:prop_off?))
    true
  end

  def self.recv_discard_first?(options, zfs_obj)
    if key_comp?(options, "discard_first", [true, false])
      key_comp?(options, "discard_first", true)
    else
      zfs_obj.recv_discard_first
    end
  end
  VOLUME_UNSUPPORTED_RECV_PROPERTIES = %w[
    canmount
    mountpoint
    quota
  ].freeze

  def self.unsupported_volume_recv_prop?(prop_spec)
    prop_name = prop_spec.to_s.split("=", 2).first.to_s.strip.downcase
    VOLUME_UNSUPPORTED_RECV_PROPERTIES.include?(prop_name)
  end

  def self.zfs_recv_com(options, extra_opts, props, target, warn_deprecated: true, command_prefix: nil)
    zfs_obj = props.is_a?(ZfsMgmt::Zfs) ? props : ZfsMgmt::Zfs.from_zfs_props("", props)
    zfs_recv_com = [ZfsMgmt.global_options[:zfs_binary], "recv"]
    zfs_recv_com.push("-s") if recv_state_enabled?(options, zfs_obj)
    recv_opts = {
      "noop" => "-n",
      "drop_holds" => "-h",
      "unmount" => "-u",
      "discard_first" => "-d",
      "force" => "-F"
    }
    recv_opts.each do |p, o|
      # allow the command line options to override the properties value
      if key_comp?(options, p, [true, false])
        zfs_recv_com.push(o) if key_comp?(options, p, true)
      elsif zfs_obj.public_send("recv_#{p}")
        zfs_recv_com.push(o)
      end
    end
    zfs_recv_com.push("-v") if key_comp?(options, "verbose", ["receive", "recv"])
    volume = zfs_obj.volume?
    cli_exclude = options.key?(:exclude) ? options[:exclude] : options["exclude"]
    cli_option = options.key?(:option) ? options[:option] : options["option"]
    excludes = resolve_excludes(zfs_obj, cli_exclude)
    overrides = resolve_overrides(zfs_obj, cli_option).map { |k, v| "#{k}=#{v}" }
    [["-x", excludes], ["-o", overrides]].each do |flag, values|
      next unless values

      values.each do |val|
        if volume && unsupported_volume_recv_prop?(val)
          ZfsMgmt.logger.debug("skipping #{flag} #{val} for volume #{zfs_obj.name}")
          next
        end
        zfs_recv_com.push(flag, val)
      end
    end
    zfs_recv_com += extra_opts
    _, target_path = parse_destination(target)
    zfs_recv_com.push(dq(target_path))

    prefix = command_prefix.nil? ? recv_command_prefix(options, zfs_obj, target, warn_deprecated: warn_deprecated) : command_prefix
    unless prefix.empty?
      if mbuffer_enabled?(options, zfs_obj)
        zfs_recv_com = mbuffer_command(options, zfs_obj, side: :recv, remote: true) + zfs_recv_com
      end
      zfs_recv_com = prefix + [sq(zfs_recv_com.join(" "))]
    end
    zfs_recv_com
  end

  def self.effective_remote(options, props, target = nil, warn_deprecated: true)
    opts = options || {}
    opt_remote = opts.key?(:remote) ? opts[:remote] : opts["remote"]
    opt_remote = nil if opt_remote.respond_to?(:empty?) && opt_remote.empty?

    if warn_deprecated && opt_remote
      warn_deprecated_remote("CLI --remote")
    end

    if target
      target_remote, = parse_destination(target)
      return target_remote if target_remote
    end

    if props.is_a?(ZfsMgmt::Zfs)
      return props.destination_explicit_remote if props.destinations.length <= 1 && props.destination_explicit_remote
      return opt_remote if opt_remote
      return props.remote
    elsif props.is_a?(Hash)
      raw_dest = props["zfsmgmt:destination"]
      if raw_dest && !raw_dest.is_a?(Array) && !raw_dest.to_s.include?(",")
        prop_dest_remote, = parse_destination(raw_dest)
        return prop_dest_remote if prop_dest_remote
      end
      return opt_remote if opt_remote
      return props["zfsmgmt:remote"]
    end

    opt_remote
  end

  def self.recv_command_prefix(options, props, target = nil, warn_deprecated: true)
    remote = effective_remote(options, props, target, warn_deprecated: warn_deprecated)
    return [] unless remote && !remote.empty?

    zfs_obj = props.is_a?(ZfsMgmt::Zfs) ? props : ZfsMgmt::Zfs.from_zfs_props("", props || {})
    ssh_command_prefix(remote, resolve_ssh_config(zfs_obj))
  end

  def self.zfs_send_estimate(com, command_prefix: [])
    lcom = com.dup
    lcom.pop() if lcom.last == "|" # remove the pipe symbol
    precom = [lcom.shift, lcom.shift]
    lcom.unshift("-P") unless lcom.include?("-P")
    lcom.unshift("-n")
    lcom = precom + lcom
    if command_prefix && !command_prefix.empty?
      lcom = command_prefix + [sq(lcom.join(" ")), "2>&1"]
    else
      lcom.push("2>&1")
    end
    ZfsMgmt.logger.debug(lcom.join(" "))
    total = 0
    `#{lcom.join(" ")}`.each_line do |l|
      if (m = /^size\s+(\d+)$/.match(l))
        return m[1].to_i
      elsif (m = /^incremental\s+.+?\s+.+?\s+(\d+)$/.match(l))
        total += m[1].to_i
      end
    end
    if total > 0
      return total
    end
    ZfsMgmt.logger.error("no estimate available")
    nil
  end

  def self.pv_command(options, estimate)
    a = []
    a += [options[:pv_binary], "-prb"]
    if estimate
      a += ["-e", "-s", estimate]
    end
    a.push("|")
    a
  end

  def self.sq(s)
    "'#{s}'"
  end

  def self.dq(s)
    "\"#{s}\""
  end

  def self.prop_on?(v)
    ["true", "on"].include?(v)
  end

  def self.match_filter?(zfs, filter)
    /#{filter}/ =~ zfs
  end

  def self.match_value?(actual, expected)
    if expected.is_a?(Array)
      expected.include?(actual)
    elsif expected.is_a?(Hash)
      expected.key?(actual)
    elsif expected.is_a?(Method) || expected.is_a?(Proc)
      expected.call(actual)
    elsif expected.is_a?(Regexp)
      expected =~ actual
    else
      # string, boolean, numbers?
      actual == expected
    end
  end

  def self.key_comp?(h, p, v = method(:prop_on?))
    # ZfsMgmt.logger.debug("p:#{p}\th[p]:#{h[p]}\tv:#{v}")
    return false unless h.has_key?(p)
    match_value?(h[p], v)
  end

  def self.set_log_level(sev = nil)
    sev = ENV["ZFS_MGMT_LOGLEVEL"] if sev.nil? || sev.to_s.strip.empty?
    return if sev.nil? || sev.to_s.strip.empty?
    case sev.to_s.strip.downcase
    when "debug"
      ZfsMgmt.logger.level = Logger::DEBUG
    when "info"
      ZfsMgmt.logger.level = Logger::INFO
    when "warn"
      ZfsMgmt.logger.level = Logger::WARN
    when "error"
      ZfsMgmt.logger.level = Logger::ERROR
    when "fatal"
      ZfsMgmt.logger.level = Logger::FATAL
    when "unknown", "off", "none", "silent"
      ZfsMgmt.logger.level = Logger::UNKNOWN
    when /\A\d+\z/
      ZfsMgmt.logger.level = sev.to_i
    end
  end
  set_log_level
  def self.zfs_send_all(options)
    zfs_managed_list(filter: options[:filter],
      property_match: {send_enabled: true}).each do |zfs|
      unless zfs.send_enabled
        ZfsMgmt.logger.debug("skipping filesystem with send disabled: #{zfs.name}")
        next
      end
      if zfs.destinations.empty?
        ZfsMgmt.logger.error("#{zfs.name}: you must specify a destination zfs path via the user property zfsmgmt:destination, skipping")
        next
      end
      if zfs.snapshots.empty?
        ZfsMgmt.logger.debug("not processing #{zfs.name} as there are no snapshots")
        next
      end
      zfs_send(options, zfs)
    end
  end

  def self.zfs_recv_all(options)
    filter = options[:filter] || ".+"
    all_local = zfsget(properties: ["all"])
    candidates = zfs_managed_list(filter: filter,
      property_match: {recv_enabled: true},
      include_config_only: true,
      local_datasets: all_local)
    processed_local = {}

    candidates.sort_by { |z| [z.name.count("/"), z.name] }.each do |zfs|
      unless zfs.recv_enabled
        ZfsMgmt.logger.debug("skipping filesystem with recv disabled: #{zfs.name}")
        next
      end
      next if processed_local[zfs.name]

      if zfs.source.nil? || zfs.source.to_s.empty?
        ZfsMgmt.logger.error("#{zfs.name}: you must specify a source zfs path via the user property zfsmgmt:source, skipping")
        next
      end

      source_remote, source_path = parse_destination(zfs.source)
      if source_path.nil? || source_path.empty?
        ZfsMgmt.logger.error("#{zfs.name}: you must specify a source zfs path via the user property zfsmgmt:source, skipping")
        next
      end

      enumerate_descendants = !zfs.recv_local_only? && !zfs.send_replicate && !key_comp?(options, "replicate", true)
      unless enumerate_descendants
        processed_local[zfs.name] = true
        zfs_recv(options, zfs)
        next
      end

      send_prefix = source_remote ? ssh_command_prefix(source_remote, resolve_ssh_config(zfs)) : []
      begin
        remote_datasets = zfs_list_datasets(zfs: source_path,
          types: ["filesystem", "volume"],
          recursive: true,
          command_prefix: send_prefix)
      rescue ZfsGetError
        ZfsMgmt.logger.error("unable to list source datasets for #{source_path}")
        next
      end

      remote_datasets.each do |remote_ds, remote_type|
        if remote_ds == source_path
          child_local = zfs.name
          child_zfs = zfs
          child_zfs.type = remote_type if child_zfs.type.nil? && %w[filesystem volume].include?(remote_type)
        elsif remote_ds.start_with?("#{source_path}/")
          rel = remote_ds.delete_prefix("#{source_path}/")
          child_local = "#{zfs.name}/#{rel}"
          if all_local.key?(child_local)
            raw = all_local[child_local].dup
            raw["type"] ||= remote_type if %w[filesystem volume].include?(remote_type)
          else
            raw = inherited_local_props_for(child_local, all_local, zfs)
            raw["type"] = remote_type if %w[filesystem volume].include?(remote_type)
          end
          child_zfs = build_zfs_from_props(child_local, raw)
        else
          next
        end

        next unless match_filter?(child_local, filter)
        next unless child_zfs.recv_enabled
        expected_source = format_destination(source_remote, remote_ds)
        next unless child_zfs.source == expected_source
        next if processed_local[child_local]

        processed_local[child_local] = true
        zfs_recv(options, child_zfs)
      end
    end
  end

  def self.lock(options)
    # open lock file, try to lock file until lock_wait has expired or
    # lock is obtained, write pid?
    return nil unless options[:lock]
    begin
      lock = File.open(options[:lock_file], File::RDWR | File::CREAT, 0o644)
    rescue Errno::ENOENT
      ZfsMgmt.logger.error("unable to open lock file (#{options[:lock_file]}), possibly the directory doesn't exist")
      raise
    end
    if lock.flock(File::LOCK_EX | File::LOCK_NB)
      lock.flock(File::LOCK_UN)
    else
      # we failed to lock so locked without NB is likely to block for some amount of time
      ZfsMgmt.logger.info("attempting to lock control file, this may block")
    end

    if options[:lock_wait] > 0
      begin
        Timeout.timeout(options[:lock_wait]) do
          return lock if lock.flock(File::LOCK_EX)
          ZfsMgmt.logger.error("flock of #{options[:lock_file]} failed")
          raise "flock failed"
        end
      rescue Timeout::Error
        ZfsMgmt.logger.error("timed out waiting to lock")
        raise
      end
    else
      # zero is wait forever!
      return lock if lock.flock(File::LOCK_EX)
      ZfsMgmt.logger.error("flock of #{options[:lock_file]} failed")
      raise "flock failed"
    end
    ZfsMgmt.logger.error("unable to obtain lock")
    raise "unknown failure in locking file"
  end

  def self.unlock(lock)
    unless lock.nil?
      lock.flock(File::LOCK_UN)
      lock.close
    end
  end

  SEND_WARN_SECONDS = 36 * 60 * 60
  SEND_CRIT_SECONDS = 72 * 60 * 60
  SEND_STATE_KEY_SEPARATOR = " -> ".freeze

  def self.send_state_db_path
    if global_options && global_options[:state_db]
      return global_options[:state_db]
    end
    dir = if Process.euid == 0
      "/var/lib/zfs_mgmt"
    elsif ENV["XDG_STATE_HOME"] && !ENV["XDG_STATE_HOME"].empty?
      File.join(ENV["XDG_STATE_HOME"], "zfs_mgmt")
    else
      File.join(Dir.home, ".local", "state", "zfs_mgmt")
    end
    File.join(dir, "send_state.pstore")
  end

  def self.send_state_store(path = send_state_db_path)
    FileUtils.mkdir_p(File.dirname(path))
    PStore.new(path)
  end

  def self.send_state_key(source, destination = nil)
    return source.to_s if destination.nil? || destination.to_s.empty?

    "#{source}#{SEND_STATE_KEY_SEPARATOR}#{destination}"
  end

  def self.record_send_state(zfs, status, destination: nil, timestamp: Time.now.to_i, operation: nil)
    exit_code = if status.nil?
      1
    elsif status.respond_to?(:exitstatus)
      status.exitstatus || ((status.respond_to?(:termsig) && status.termsig) ? 128 + status.termsig : 1)
    else
      status.to_i
    end
    key = send_state_key(zfs, destination)
    payload = {
      "source" => zfs.to_s,
      "destination" => destination,
      "timestamp" => timestamp.to_i,
      "exit" => exit_code
    }
    payload["operation"] = operation.to_s if operation && !operation.to_s.empty?
    store = send_state_store
    store.transaction do
      store[key] = JSON.generate(payload)
    end
  end

  def self.send_state_entries(filter: ".+")
    path = send_state_db_path
    return {} unless File.exist?(path)
    store = send_state_store(path)
    entries = {}
    store.transaction(true) do
      store.roots.sort.each do |key|
        key_str = key.to_s
        next unless match_filter?(key_str, filter)
        raw = store[key]
        data = raw.is_a?(String) ? JSON.parse(raw) : raw.dup
        unless data.key?("source")
          src, dst = key_str.split(SEND_STATE_KEY_SEPARATOR, 2)
          data["source"] = src
          data["destination"] = dst if dst && !data.key?("destination")
        end
        entries[key_str] = data
      end
    end
    entries
  end

  def self.send_state_delete(zfs, destination = nil)
    store = send_state_store
    store.transaction do
      if destination && !destination.to_s.empty?
        store.delete(send_state_key(zfs, destination))
      else
        store.delete(zfs)
        prefix = "#{zfs}#{SEND_STATE_KEY_SEPARATOR}"
        store.roots.each do |k|
          store.delete(k) if k.to_s.start_with?(prefix)
        end
      end
    end
  end

  def self.send_state_wipe
    store = send_state_store
    store.transaction do
      store.roots.each do |k|
        store.delete(k)
      end
    end
  end

  def self.send_state_show(check: false, filter: ".+")
    entries = send_state_entries(filter: filter)
    if check
      now = Time.now.to_i
      entries.each do |key, data|
        ts = data["timestamp"].to_i
        exit_code = data["exit"].to_i
        age = [now - ts, 0].max
        time_str = local_epoch_to_datetime(ts).to_s
        state = if exit_code != 0 || age > SEND_CRIT_SECONDS
          2
        elsif age > SEND_WARN_SECONDS
          1
        else
          0
        end
        label = send_state_key(data["source"] || key, data["destination"])
        op = (data["operation"] == "recv") ? "recv" : "send"
        puts "#{state} \"zfs_#{op} #{label}\" age=#{age};#{SEND_WARN_SECONDS};#{SEND_CRIT_SECONDS} last #{op} #{time_str} exit #{exit_code}"
      end
    else
      return if entries.empty?
      table = Text::Table.new
      table.head = ["operation", "source", "destination", "timestamp", "exit"]
      table.rows = entries.map do |key, data|
        [data["operation"] || "send", data["source"] || key, data["destination"].to_s, local_epoch_to_datetime(data["timestamp"].to_i), data["exit"]]
      end
      print table
    end
  end
end
