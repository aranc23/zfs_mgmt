require "easy_talk"

module ZfsMgmt
  class TypedHashBuilder
    def initialize(_name, type, constraints = {})
      @type = type
      @constraints = constraints || {}
    end

    def build
      schema = {type: "object"}
      schema[:description] = @constraints[:description] if @constraints[:description]
      schema[:default] = @constraints[:default] if @constraints.key?(:default)
      value_type = @type.respond_to?(:values) ? @type.values : nil
      value_type = value_type.raw_type if value_type.respond_to?(:raw_type)
      if value_type
        schema[:additionalProperties] = EasyTalk::Property.new(:_value, value_type, {}).build
      end
      schema
    end
  end
end

unless EasyTalk::Builders::Registry.registered?("T::Types::TypedHash")
  EasyTalk::Builders::Registry.register("T::Types::TypedHash", ZfsMgmt::TypedHashBuilder, collection: true)
end

module ZfsMgmt
  class Zfs
    include EasyTalk::Model

    attr_reader :provided_attributes, :destination_base, :destination_explicit_remote,
      :source_base, :source_explicit_remote

    SEND_BOOL_PROPS = %i[
      send_intermediary
      send_backup
      send_compressed
      send_embed
      send_holds
      send_large_block
      send_props
      send_raw
    ].freeze

    RECV_BOOL_PROPS = %i[
      recv_noop
      recv_drop_holds
      recv_unmount
      recv_discard_first
      recv_force
    ].freeze

    VALID_ZFS_PROPS = (
      %w[
        manage policy strategy minage matchsnaps ignoresnaps prefersnaps
        snapshot snap_prefix snap_timestamp
        send remote destination send_replicate
        recv source
        recv_state
        mbuffer mbuffer_size
        hold hold_tag
        excludes overrides ssh_config
        restic_backup restic_repository
      ] +
      SEND_BOOL_PROPS.map(&:to_s) +
      RECV_BOOL_PROPS.map(&:to_s)
    ).map { |p| "zfsmgmt:#{p}" }.freeze

    VALID_CONFIG_KEYS = (
      VALID_ZFS_PROPS.map { |p| p.sub(/\Azfsmgmt:/, "") } +
      %w[name type snapshot_recursive send_enabled recv_enabled]
    ).uniq.freeze

    define_schema do
      title "Zfs"
      description "Encapsulates zfsmgmt:* user properties for a ZFS dataset"

      property :name, String,
        description: "Full name of the ZFS dataset (e.g. tank/data)"
      property :type, String, optional: true, enum: %w[filesystem volume],
        description: "ZFS dataset type (filesystem or volume)"

      # Snapshot retention policy properties
      property :manage, T::Boolean, optional: true, default: false,
        description: "Whether snapshot retention management is enabled for this dataset"
      property :policy, String, optional: true, pattern: '\A(\d+[hdwmyHDWMY])+\z',
        description: "Snapshot retention policy specification (e.g. 10y60m104w365d168h)"
      property :strategy, String, optional: true, enum: %w[oldest youngest], default: "oldest",
        description: "Which snapshot to retain within each policy timeframe"
      property :minage, String, optional: true, pattern: '\A\d+[smhdwSMHDW]?\z',
        description: "Minimum age before a snapshot is eligible for destruction (e.g. 7D)"
      property :matchsnaps, String, optional: true,
        description: "Regular expression that snapshot names must match to satisfy retention policy"
      property :ignoresnaps, String, optional: true,
        description: "Regular expression for snapshot names to ignore during policy evaluation and destruction"
      property :prefersnaps, String, optional: true,
        description: "Regular expression for snapshot names preferred when selecting snapshots to retain"

      # Snapshot creation properties
      property :snapshot, T::Boolean, optional: true, default: false,
        description: "Whether snapshots should be created for this dataset"
      property :snapshot_recursive, T::Boolean, optional: true, default: false,
        description: "Whether snapshots should be created recursively (-r) for this dataset"
      property :snap_prefix, String, optional: true, default: "zfsmgmt",
        description: "Prefix used when naming created snapshots"
      property :snap_timestamp, String, optional: true, default: "%FT%T%z",
        description: "strftime format string used when naming created snapshots"

      # ZFS send/recv properties
      property :send_enabled, T::Boolean, optional: true, default: false, as: :send,
        description: "Whether zfs send is enabled for this dataset"
      property :remote, String, optional: true,
        description: "DEPRECATED: Remote SSH target for zfs recv (specify remote in destination instead, e.g. user@host:pool/dataset)"
      property :destination, String, optional: true,
        description: 'Destination ZFS dataset path(s) for zfs send/recv, optionally prefixed with [user@]host: (string or array of strings, e.g. backup/tank or ["backup/tank", "user@host:backup/tank"])'
      property :recv_enabled, T::Boolean, optional: true, default: false, as: :recv,
        description: "Whether zfs recv is enabled for this dataset"
      property :source, String, optional: true,
        description: "Source ZFS dataset path for zfs recv, optionally prefixed with [user@]host: (e.g. tank/data or user@host:tank/data)"

      property :send_intermediary, T::Boolean, optional: true, default: false,
        description: "Pass -I (intermediary snapshots) to zfs send"
      property :send_backup, T::Boolean, optional: true, default: false,
        description: "Pass -b (backup) to zfs send"
      property :send_compressed, T::Boolean, optional: true, default: false,
        description: "Pass -c (compressed) to zfs send"
      property :send_embed, T::Boolean, optional: true, default: false,
        description: "Pass -e (embed) to zfs send"
      property :send_holds, T::Boolean, optional: true, default: false,
        description: "Pass -h (holds) to zfs send"
      property :send_large_block, T::Boolean, optional: true, default: false,
        description: "Pass -L (large block) to zfs send"
      property :send_props, T::Boolean, optional: true, default: false,
        description: "Pass -p (properties) to zfs send"
      property :send_raw, T::Boolean, optional: true, default: false,
        description: "Pass -w (raw) to zfs send"
      property :send_replicate, T::Boolean, optional: true, default: false,
        description: "Pass -R (replicate) to zfs send"

      property :recv_state, T::Boolean, optional: true, default: true,
        description: "Pass -s (save partial receive state) to zfs recv"
      property :recv_noop, T::Boolean, optional: true, default: false,
        description: "Pass -n (noop) to zfs recv"
      property :recv_drop_holds, T::Boolean, optional: true, default: false,
        description: "Pass -h (drop holds) to zfs recv"
      property :recv_unmount, T::Boolean, optional: true, default: false,
        description: "Pass -u (unmount) to zfs recv"
      property :recv_discard_first, T::Boolean, optional: true, default: false,
        description: "Pass -d (discard first path element) to zfs recv"
      property :recv_force, T::Boolean, optional: true, default: false,
        description: "Pass -F (force rollback) to zfs recv"
      property :excludes, T::Array[String], optional: true,
        description: "ZFS properties to exclude on zfs recv (-x)"
      property :overrides, T::Hash[String, String], optional: true,
        description: "ZFS property overrides to set on zfs recv (-o property=value)"
      property :ssh_config, T::Hash[String, String], optional: true,
        description: "SSH options passed via -o option=value (merged with BatchMode=yes default and top-level ssh_config)"
      property :mbuffer, T::Boolean, optional: true, default: true,
        description: "Whether to insert mbuffer between zfs send and zfs recv"
      property :mbuffer_size, String, optional: true,
        description: "Buffer size passed to mbuffer -m option (e.g. 512M, 1G)"
      property :hold, T::Boolean, optional: true, default: false,
        description: "Whether to automatically manage ZFS snapshot holds during zfs send/recv"
      property :hold_tag, String, optional: true, pattern: '\A\S+\z',
        description: 'ZFS hold tag prefix used for automatic snapshot hold management (defaults to "zfsmgmt"; scoped per transfer leg as <hold_tag>:send:<host>:<dataset> or <hold_tag>:recv:<host>:<dataset>)'

      # Restic backup properties
      property :restic_backup, T::Boolean, optional: true, default: false,
        description: "Whether restic backup is enabled for this dataset"
      property :restic_repository, String, optional: true,
        description: "Target restic repository for backups"
    end

    validate :validate_destination
    validate :validate_source
    validate :validate_excludes
    validate :validate_overrides
    validate :validate_ssh_config
    validate :validate_mbuffer
    validate :validate_mbuffer_size
    validate :validate_hold
    validate :validate_hold_tag
    validate :validate_hold_mutual_exclusion

    def initialize(attributes = {})
      attrs = attributes.transform_keys(&:to_sym)
      @snapshots = attrs.delete(:snapshots) if attrs.key?(:snapshots)
      @destination_relative_path = attrs.delete(:destination_relative_path) if attrs.key?(:destination_relative_path)
      @destination_base = attrs.delete(:destination_base) if attrs.key?(:destination_base)
      @destination_entries = attrs.delete(:destination_entries) if attrs.key?(:destination_entries)
      explicit_remote_provided = attrs.key?(:destination_explicit_remote)
      @destination_explicit_remote = attrs.delete(:destination_explicit_remote) if explicit_remote_provided
      @source_relative_path = attrs.delete(:source_relative_path) if attrs.key?(:source_relative_path)
      @source_base = attrs.delete(:source_base) if attrs.key?(:source_base)
      source_explicit_remote_provided = attrs.key?(:source_explicit_remote)
      @source_explicit_remote = attrs.delete(:source_explicit_remote) if source_explicit_remote_provided
      @recv_local_only = attrs.key?(:recv_local_only) ? !!attrs.delete(:recv_local_only) : false
      @raw_zfs_props = attrs.delete(:raw_zfs_props) if attrs.key?(:raw_zfs_props)
      @config_merged = attrs.key?(:config_merged) ? !!attrs.delete(:config_merged) : false
      if attrs.key?(:send) && !attrs.key?(:send_enabled)
        attrs[:send_enabled] = attrs.delete(:send)
      end
      if attrs.key?(:recv) && !attrs.key?(:recv_enabled)
        attrs[:recv_enabled] = attrs.delete(:recv)
      end
      @provided_attributes = attrs.keys.to_set
      if !source_explicit_remote_provided && attrs[:source].is_a?(String)
        @source_explicit_remote = ZfsMgmt.parse_destination(attrs[:source]).first
      end

      raw_dest = attrs[:destination]
      valid_dest_input = raw_dest.is_a?(String) || (raw_dest.is_a?(Array) && raw_dest.all? { |item| item.is_a?(String) })
      if @destination_entries.nil? && valid_dest_input
        parsed_dests = ZfsMgmt.parse_destinations(raw_dest)
        @destination_entries = parsed_dests.map do |dest|
          {
            resolved: dest,
            base: dest,
            explicit_remote: ZfsMgmt.parse_destination(dest).first
          }
        end
      end

      unless explicit_remote_provided
        @destination_explicit_remote = (@destination_entries && @destination_entries.length == 1) ? @destination_entries.first[:explicit_remote] : nil
      end

      if attrs.key?(:remote) && !attrs[:remote].nil? && !attrs[:remote].to_s.empty?
        remote_val = attrs[:remote].to_s
        ctx = (attrs[:name].nil? || attrs[:name].to_s.empty?) ? nil : attrs[:name].to_s
        ZfsMgmt.warn_deprecated_remote(ctx)
        if @destination_entries && !@destination_entries.empty?
          @destination_entries = @destination_entries.map do |entry|
            if entry[:explicit_remote].nil?
              _, resolved_path = ZfsMgmt.parse_destination(entry[:resolved])
              _, base_path = ZfsMgmt.parse_destination(entry[:base])
              {
                resolved: ZfsMgmt.format_destination(remote_val, resolved_path),
                base: ZfsMgmt.format_destination(remote_val, base_path),
                explicit_remote: nil
              }
            else
              entry
            end
          end
          resolved_list = @destination_entries.map { |e| e[:resolved] }
          attrs[:destination] = (raw_dest.is_a?(Array) || resolved_list.length > 1) ? resolved_list : resolved_list.first
          if @destination_base
            base_list = @destination_entries.map { |e| e[:base] }
            @destination_base = (raw_dest.is_a?(Array) || base_list.length > 1) ? base_list : base_list.first
          end
        end
      end
      attrs[:excludes] = [] unless attrs.key?(:excludes)
      if attrs.key?(:overrides)
        if attrs[:overrides].is_a?(Hash)
          attrs[:overrides] = attrs[:overrides].each_with_object({}) { |(k, v), h| h[k.to_s] = v }
        end
      else
        attrs[:overrides] = {}
      end
      if attrs.key?(:ssh_config)
        if attrs[:ssh_config].is_a?(Hash)
          attrs[:ssh_config] = attrs[:ssh_config].each_with_object({}) { |(k, v), h| h[k.to_s] = v }
        end
      else
        attrs[:ssh_config] = {}
      end
      super(attrs)
    end

    def config_merged?
      @config_merged
    end

    def override_options
      return [] unless overrides.is_a?(Hash)

      overrides.reject { |_k, v| v == ZfsMgmt::KNOCKOUT_PREFIX }.map { |k, v| "#{k}=#{v}" }
    end

    def send=(value)
      self.send_enabled = value
    end

    def send?
      send_enabled == true
    end

    def recv=(value)
      self.recv_enabled = value
    end

    def recv?
      recv_enabled == true
    end

    def recv_local_only?
      @recv_local_only == true
    end

    def inherited_zfs_props
      ZfsMgmt.extract_inherited_props(name, @raw_zfs_props)
    end

    def volume?
      type == "volume"
    end

    def snapshots
      return @snapshots unless @snapshots.nil?

      @snapshots = ZfsMgmt.zfsget(
        properties: %w[name creation userrefs used written referenced],
        types: ["snapshot"],
        zfs: name
      )
    end

    attr_writer :snapshots

    def snapshots_loaded?
      !@snapshots.nil?
    end

    def reload_snapshots!
      @snapshots = nil
      snapshots
    end

    def destinations
      return @destination_entries.map { |e| e[:resolved] } if @destination_entries

      ZfsMgmt.parse_destinations(destination)
    end

    def destination_entries
      return @destination_entries if @destination_entries

      ZfsMgmt.parse_destinations(destination).map do |dest|
        {
          resolved: dest,
          base: dest,
          explicit_remote: ZfsMgmt.parse_destination(dest).first
        }
      end
    end

    def destination_remote
      ZfsMgmt.parse_destination(destinations.first).first
    end

    def destination_path
      ZfsMgmt.parse_destination(destinations.first).last
    end

    def resolved_destination(override = nil)
      return destination unless override

      ov_remote, ov_path = ZfsMgmt.parse_destination(override)
      rel = @destination_relative_path || File.basename(name)
      ZfsMgmt.format_destination(ov_remote, File.join(ov_path, rel))
    end

    def base_destination(override = nil)
      return override if override

      @destination_base || destination
    end

    def discard_first_for(base)
      return nil unless base

      base_remote, base_path = ZfsMgmt.parse_destination(base)
      rel = name.include?("/") ? name.split("/", 2).last : nil
      joined = (rel && !rel.empty?) ? File.join(base_path, rel) : base_path
      ZfsMgmt.format_destination(base_remote, joined)
    end

    def discard_first_destination(override = nil)
      base = base_destination(override)
      return nil unless base

      if base.is_a?(Array)
        base.map { |b| discard_first_for(b) }
      else
        discard_first_for(base)
      end
    end

    def source_remote
      ZfsMgmt.parse_destination(source).first
    end

    def source_path
      ZfsMgmt.parse_destination(source).last
    end

    def base_source(override = nil)
      return override if override

      @source_base || source
    end

    def resolved_source(override = nil)
      return source unless override

      ov_remote, ov_path = ZfsMgmt.parse_destination(override)
      return nil if ov_path.nil? || ov_path.empty?

      rel = @source_relative_path.to_s
      joined = rel.empty? ? ov_path : File.join(ov_path, rel)
      ZfsMgmt.format_destination(ov_remote, joined)
    end

    def self.relative_path_for(name, prop_src)
      if prop_src == "local"
        File.basename(name)
      elsif prop_src && (m = /\Ainherited from (.+)\z/.match(prop_src))
        File.join(File.basename(m[1]), name.sub(m[1], ""))
      end
    end

    def self.source_relative_path_for(name, prop_src)
      if prop_src == "local"
        ""
      elsif prop_src && (m = /\Ainherited from (.+)\z/.match(prop_src))
        ancestor = m[1]
        prefix = "#{ancestor}/"
        name.start_with?(prefix) ? name.delete_prefix(prefix) : ""
      end
    end

    def self.warn_unknown_zfs_props(name, props)
      props.each_key do |key|
        key_str = key.to_s
        next unless key_str.start_with?("zfsmgmt:")
        next if key_str.end_with?("@source")
        next if VALID_ZFS_PROPS.include?(key_str)

        target = (name.nil? || name.empty?) ? "" : " on #{name}"
        ZfsMgmt.logger&.warn("unknown zfsmgmt property '#{key_str}'#{target}")
      end
    end

    def self.from_zfs_props(name, props = {}, config_merged: false, raw_zfs_props: nil)
      props ||= {}
      warn_unknown_zfs_props(name, props)
      attrs = {name: name, config_merged: config_merged}
      attrs[:type] = props["type"] if props.key?("type")

      attrs[:manage] = ZfsMgmt.prop_on?(props["zfsmgmt:manage"])
      attrs[:policy] = props["zfsmgmt:policy"] if props.key?("zfsmgmt:policy")
      attrs[:strategy] = props["zfsmgmt:strategy"] if props.key?("zfsmgmt:strategy")
      attrs[:minage] = props["zfsmgmt:minage"] if props.key?("zfsmgmt:minage")
      attrs[:matchsnaps] = props["zfsmgmt:matchsnaps"] if props.key?("zfsmgmt:matchsnaps")
      attrs[:ignoresnaps] = props["zfsmgmt:ignoresnaps"] if props.key?("zfsmgmt:ignoresnaps")
      attrs[:prefersnaps] = props["zfsmgmt:prefersnaps"] if props.key?("zfsmgmt:prefersnaps")

      # Interpret zfsmgmt:snapshot taking its @source into account
      snap_val = props["zfsmgmt:snapshot"]
      snap_src = props["zfsmgmt:snapshot@source"]
      if ZfsMgmt.prop_on?(snap_val)
        attrs[:snapshot] = true
        attrs[:snapshot_recursive] = false
      elsif %w[recursive local].include?(snap_val) && %w[local received].include?(snap_src)
        attrs[:snapshot] = true
        attrs[:snapshot_recursive] = (snap_val == "recursive")
      else
        attrs[:snapshot] = false
        attrs[:snapshot_recursive] = false
      end

      attrs[:snap_prefix] = props["zfsmgmt:snap_prefix"] if props.key?("zfsmgmt:snap_prefix")
      attrs[:snap_timestamp] = props["zfsmgmt:snap_timestamp"] if props.key?("zfsmgmt:snap_timestamp")

      # Interpret zfsmgmt:send and zfsmgmt:send_replicate taking @source into account
      send_val = props["zfsmgmt:send"]
      send_src = props["zfsmgmt:send@source"]
      rep_val = props["zfsmgmt:send_replicate"]
      rep_src = props["zfsmgmt:send_replicate@source"]

      replicated_descendant = ZfsMgmt.prop_on?(rep_val) && !rep_src.nil? && rep_src != "local"
      attrs[:send_replicate] = ZfsMgmt.prop_on?(rep_val) && !replicated_descendant

      attrs[:send_enabled] =
        if send_src == "received" || replicated_descendant
          false
        elsif ZfsMgmt.prop_on?(send_val)
          true
        elsif send_val == "local" && send_src == "local"
          true
        else
          false
        end

      attrs[:remote] = props["zfsmgmt:remote"] if props.key?("zfsmgmt:remote")

      # Interpret zfsmgmt:destination taking @source into account
      if props.key?("zfsmgmt:destination")
        raw_dest_prop = props["zfsmgmt:destination"]
        dest_bases = ZfsMgmt.parse_destinations(raw_dest_prop)
        dest_src = props["zfsmgmt:destination@source"]
        prop_remote = props["zfsmgmt:remote"]
        prop_remote = nil if prop_remote && prop_remote.to_s.empty?
        rel = relative_path_for(name, dest_src)
        if rel && !dest_bases.empty?
          entries = dest_bases.each_with_object([]) do |dest_base, acc|
            explicit_remote, base_path = ZfsMgmt.parse_destination(dest_base)
            if base_path.nil? || base_path.empty?
              ZfsMgmt.logger&.warn("ignoring destination '#{dest_base}' on #{name}: missing dataset path")
              next
            end
            effective_remote = explicit_remote || prop_remote
            acc << {
              resolved: ZfsMgmt.format_destination(effective_remote, File.join(base_path, rel)),
              base: ZfsMgmt.format_destination(effective_remote, base_path),
              explicit_remote: explicit_remote
            }
          end
          unless entries.empty?
            as_array = raw_dest_prop.is_a?(Array) || entries.length > 1
            attrs[:destination] = as_array ? entries.map { |e| e[:resolved] } : entries.first[:resolved]
            attrs[:destination_base] = as_array ? entries.map { |e| e[:base] } : entries.first[:base]
            attrs[:destination_explicit_remote] = (entries.length == 1) ? entries.first[:explicit_remote] : nil
            attrs[:destination_entries] = entries
            attrs[:destination_relative_path] = rel
          end
        end
      end

      # Interpret zfsmgmt:recv taking @source into account
      recv_val = props["zfsmgmt:recv"]
      recv_src = props["zfsmgmt:recv@source"]
      attrs[:recv_enabled] =
        if recv_src == "received" || replicated_descendant
          false
        elsif ZfsMgmt.prop_on?(recv_val)
          true
        elsif recv_val == "local" && recv_src == "local"
          true
        else
          false
        end
      attrs[:recv_local_only] = (recv_val == "local" && recv_src == "local" && attrs[:recv_enabled])
      attrs[:raw_zfs_props] = (if raw_zfs_props.nil?
                                 config_merged ? {} : props.dup
                               else
                                 raw_zfs_props.dup
      end)

      # Interpret zfsmgmt:source taking @source into account
      if props.key?("zfsmgmt:source")
        raw_source_prop = props["zfsmgmt:source"]
        source_src = props["zfsmgmt:source@source"]
        rel = source_relative_path_for(name, source_src)
        if !rel.nil? && raw_source_prop.is_a?(String) && !raw_source_prop.strip.empty?
          source_base = raw_source_prop.strip
          explicit_remote, base_path = ZfsMgmt.parse_destination(source_base)
          if base_path.nil? || base_path.empty?
            ZfsMgmt.logger&.warn("ignoring source '#{source_base}' on #{name}: missing dataset path")
          else
            resolved_path = rel.empty? ? base_path : File.join(base_path, rel)
            attrs[:source] = ZfsMgmt.format_destination(explicit_remote, resolved_path)
            attrs[:source_base] = ZfsMgmt.format_destination(explicit_remote, base_path)
            attrs[:source_explicit_remote] = explicit_remote
            attrs[:source_relative_path] = rel
          end
        end
      end

      SEND_BOOL_PROPS.each do |prop|
        key = "zfsmgmt:#{prop}"
        attrs[prop] = ZfsMgmt.prop_on?(props[key]) if props.key?(key)
      end

      attrs[:recv_state] = !ZfsMgmt.prop_off?(props["zfsmgmt:recv_state"]) if props.key?("zfsmgmt:recv_state")

      RECV_BOOL_PROPS.each do |prop|
        key = "zfsmgmt:#{prop}"
        attrs[prop] = ZfsMgmt.prop_on?(props[key]) if props.key?(key)
      end

      if props.key?("zfsmgmt:excludes")
        attrs[:excludes] = ZfsMgmt.parse_excludes(props["zfsmgmt:excludes"])
      end

      if props.key?("zfsmgmt:overrides")
        ctx = (name.nil? || name.empty?) ? nil : name
        attrs[:overrides] = ZfsMgmt.parse_overrides(props["zfsmgmt:overrides"], context: ctx)
      end

      if props.key?("zfsmgmt:ssh_config")
        ctx = (name.nil? || name.empty?) ? nil : name
        attrs[:ssh_config] = ZfsMgmt.parse_ssh_config(props["zfsmgmt:ssh_config"], context: ctx)
      end

      attrs[:mbuffer] = !ZfsMgmt.prop_off?(props["zfsmgmt:mbuffer"]) if props.key?("zfsmgmt:mbuffer")
      attrs[:mbuffer_size] = props["zfsmgmt:mbuffer_size"] if props.key?("zfsmgmt:mbuffer_size")
      attrs[:hold] = ZfsMgmt.prop_on?(props["zfsmgmt:hold"]) if props.key?("zfsmgmt:hold")
      attrs[:hold_tag] = props["zfsmgmt:hold_tag"] if props.key?("zfsmgmt:hold_tag")

      attrs[:restic_backup] = ZfsMgmt.prop_on?(props["zfsmgmt:restic_backup"]) if props.key?("zfsmgmt:restic_backup")
      attrs[:restic_repository] = props["zfsmgmt:restic_repository"] if props.key?("zfsmgmt:restic_repository")

      new(attrs)
    end

    private

    def validate_destination
      return if destination.nil?

      valid = destination.is_a?(String) || (destination.is_a?(Array) && destination.all? { |item| item.is_a?(String) })
      return if valid

      errors.add(:destination, "must be a string or an array of strings")
    end

    def validate_source
      return if source.nil? || source.is_a?(String)

      errors.add(:source, "must be a string")
    end

    def validate_excludes
      return if excludes.nil?

      unless excludes.is_a?(Array) && excludes.all? { |item| item.is_a?(String) }
        errors.add(:excludes, "must be an array of strings")
      end
    end

    def validate_overrides
      validate_string_hash(:overrides, overrides, "hash of property=value pairs")
    end

    def validate_ssh_config
      validate_string_hash(:ssh_config, ssh_config, "hash of option=value pairs")
    end

    def validate_mbuffer
      return if mbuffer.nil? || mbuffer == true || mbuffer == false

      errors.add(:mbuffer, "must be a boolean")
    end

    def validate_mbuffer_size
      return if mbuffer_size.nil? || mbuffer_size.is_a?(String)

      errors.add(:mbuffer_size, "must be a string")
    end

    def validate_hold
      return if hold.nil? || hold == true || hold == false

      errors.add(:hold, "must be a boolean")
    end

    def validate_hold_tag
      return if hold_tag.nil?

      unless hold_tag.is_a?(String) && !hold_tag.empty? && !hold_tag.match?(/\s/)
        errors.add(:hold_tag, "must be a non-empty string without whitespace")
      end
    end

    def validate_hold_mutual_exclusion
      return unless hold == true && send_holds == true

      errors.add(:hold, "cannot be enabled together with send_holds")
    end

    def validate_string_hash(attr, value, expected_desc)
      return if value.nil?

      if value.is_a?(Array)
        errors.add(attr, "must be a #{expected_desc} (use [zfs.\"#{name}\".#{attr}], not [[zfs.\"#{name}\".#{attr}]])")
        return
      end

      unless value.is_a?(Hash)
        errors.add(attr, "must be a #{expected_desc}")
        return
      end

      value.each do |k, v|
        unless k.is_a?(String) && v.is_a?(String)
          errors.add(attr, "#{k}: property and value must be strings")
        end
      end
    end
  end
end
