require "spec_helper"
require "tmpdir"

RSpec.describe ZfsMgmt::Config do
  describe "EasyTalk schema and validations" do
    it "includes EasyTalk::Model and generates a JSON schema with excludes, overrides, and zfs" do
      expect(described_class.ancestors).to include(EasyTalk::Model)

      schema = described_class.json_schema
      expect(schema["type"]).to eq("object")

      props = schema["properties"]
      expect(props.keys).to include("excludes", "overrides", "ssh_config", "mbuffer", "mbuffer_size", "hold", "hold_tag", "zfs")
      expect(props["excludes"]["type"]).to eq("array")
      expect(props["excludes"]["items"]).to eq({"type" => "string"})
      expect(props["overrides"]["type"]).to eq("object")
      expect(props["overrides"]["additionalProperties"]).to eq({"type" => "string"})
      expect(props["ssh_config"]["type"]).to eq("object")
      expect(props["ssh_config"]["additionalProperties"]).to eq({"type" => "string"})
      expect(props["mbuffer"]["type"]).to eq("boolean")
      expect(props["mbuffer_size"]["type"]).to eq("string")
      expect(props["hold"]["type"]).to eq("boolean")
      expect(props["hold_tag"]["type"]).to eq("string")
      expect(props["zfs"]["type"]).to eq("object")
      expect(props["zfs"]["additionalProperties"]["type"]).to eq("object")
      expect(props["zfs"]["additionalProperties"]["properties"].keys).to include("send", "destination", "recv", "source", "remote", "excludes", "overrides", "ssh_config", "mbuffer", "mbuffer_size", "hold", "hold_tag")
    end

    it "applies sensible defaults and validates valid configs" do
      cfg = described_class.new
      expect(cfg).to be_valid
      expect(cfg.excludes).to eq([])
      expect(cfg.overrides).to eq({})
      expect(cfg.override_options).to eq([])
      expect(cfg.ssh_config).to eq({})
      expect(cfg.mbuffer).to be_nil
      expect(cfg.mbuffer_size).to be_nil
      expect(cfg.hold).to be_nil
      expect(cfg.hold_tag).to be_nil
      expect(cfg.zfs).to eq({})
    end

    it "rejects invalid overrides, ssh_config, mbuffer, mbuffer_size, and excludes values" do
      non_hash = described_class.from_hash("overrides" => ["canmount=noauto"])
      expect(non_hash).not_to be_valid
      expect(non_hash.errors[:overrides]).not_to be_empty

      bad_val = described_class.from_hash("overrides" => {"canmount" => 123})
      expect(bad_val).not_to be_valid
      expect(bad_val.errors[:overrides]).not_to be_empty

      arr_ssh = described_class.from_hash("ssh_config" => [{"BatchMode" => "no"}])
      expect(arr_ssh).not_to be_valid
      expect(arr_ssh.errors[:ssh_config]).not_to be_empty

      bad_ssh_val = described_class.from_hash("ssh_config" => {"ConnectTimeout" => 10})
      expect(bad_ssh_val).not_to be_valid
      expect(bad_ssh_val.errors[:ssh_config]).not_to be_empty

      bad_mbuffer = described_class.from_hash("mbuffer" => "false")
      expect(bad_mbuffer).not_to be_valid
      expect(bad_mbuffer.errors[:mbuffer]).not_to be_empty

      bad_mbuffer_size = described_class.from_hash("mbuffer_size" => 512)
      expect(bad_mbuffer_size).not_to be_valid
      expect(bad_mbuffer_size.errors[:mbuffer_size]).not_to be_empty

      bad_per_zfs_mbuffer = described_class.from_hash("zfs" => {"pool/ds" => {"mbuffer" => "no"}})
      expect(bad_per_zfs_mbuffer).not_to be_valid
      expect(bad_per_zfs_mbuffer.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/mbuffer")

      bad_per_zfs_mbuffer_size = described_class.from_hash("zfs" => {"pool/ds" => {"mbuffer_size" => 256}})
      expect(bad_per_zfs_mbuffer_size).not_to be_valid
      expect(bad_per_zfs_mbuffer_size.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/mbuffer_size")

      bad_hold = described_class.from_hash("hold" => "true")
      expect(bad_hold).not_to be_valid
      expect(bad_hold.errors[:hold]).not_to be_empty

      bad_hold_tag = described_class.from_hash("hold_tag" => "has space")
      expect(bad_hold_tag).not_to be_valid
      expect(bad_hold_tag.errors[:hold_tag]).not_to be_empty

      bad_empty_hold_tag = described_class.from_hash("hold_tag" => "")
      expect(bad_empty_hold_tag).not_to be_valid
      expect(bad_empty_hold_tag.errors[:hold_tag]).not_to be_empty

      bad_per_zfs_hold = described_class.from_hash("zfs" => {"pool/ds" => {"hold" => "yes"}})
      expect(bad_per_zfs_hold).not_to be_valid
      expect(bad_per_zfs_hold.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/hold")

      bad_per_zfs_hold_tag = described_class.from_hash("zfs" => {"pool/ds" => {"hold_tag" => "bad tag"}})
      expect(bad_per_zfs_hold_tag).not_to be_valid
      expect(bad_per_zfs_hold_tag.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/hold_tag")

      bad_excl = described_class.from_hash("excludes" => "mountpoint")
      expect(bad_excl).not_to be_valid
      expect(bad_excl.errors[:excludes]).not_to be_empty

      bad_excl_elem = described_class.from_hash("excludes" => [123])
      expect(bad_excl_elem).not_to be_valid
      expect(bad_excl_elem.errors[:excludes]).not_to be_empty
    end

    it "omits ** knockout entries from override_options" do
      cfg = described_class.from_hash("overrides" => {"canmount" => "**", "readonly" => "on"})
      expect(cfg).to be_valid
      expect(cfg.override_options).to eq(["readonly=on"])
    end

    it "rejects invalid nested Zfs properties" do
      cfg = described_class.from_hash(
        "zfs" => {
          "tank/data" => {
            "policy" => "bogus",
            "strategy" => "invalid"
          }
        }
      )
      expect(cfg).not_to be_valid
      expect(cfg.errors[:zfs].join).to include("tank/data")
    end
  end

  describe ".load_dir and .load_files" do
    it "returns an empty valid Config when the directory is missing or empty" do
      expect(described_class.load_dir("/nonexistent/zfsmgr/config/dir")).to be_valid

      Dir.mktmpdir do |dir|
        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.excludes).to eq([])
        expect(cfg.overrides).to eq({})
        expect(cfg.zfs).to eq({})
      end
    end

    it "loads and merges *.toml files in sort() order with later files replacing earlier values" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "00-base.toml"), <<~TOML)
          excludes = ["mountpoint", "sharenfs"]

          [overrides]
          readonly = "on"
          canmount = "off"

          [zfs."pool/zfs"]
          manage = true
          policy = "30d"
          remote = "root@oldhost"

          [zfs."pool/zfs/zfs2"]
          send = true
          destination = "otherpool"
          remote = "root@host"
        TOML

        File.write(File.join(dir, "50-local.toml"), <<~TOML)
          excludes = ["mountpoint"]

          [overrides]
          canmount = "noauto"
          atime = "off"

          [zfs."pool/zfs"]
          remote = "root@newhost"

          [zfs."pool/zfs/zfs2"]
          send_compressed = true
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.excludes).to eq(["mountpoint"])
        expect(cfg.overrides).to eq({
          "readonly" => "on",
          "canmount" => "noauto",
          "atime" => "off"
        })
        expect(cfg.override_options).to eq(["readonly=on", "canmount=noauto", "atime=off"])

        parent = cfg.zfs["pool/zfs"]
        expect(parent).to be_a(ZfsMgmt::Zfs)
        expect(parent.manage).to eq(true)
        expect(parent.policy).to eq("30d")
        expect(parent.remote).to eq("root@newhost")

        child = cfg.zfs["pool/zfs/zfs2"]
        expect(child).to be_a(ZfsMgmt::Zfs)
        expect(child.send_enabled).to eq(true)
        expect(child.destination).to eq("root@host:otherpool/zfs2")
        expect(child.destination_remote).to eq("root@host")
        expect(child.destination_path).to eq("otherpool/zfs2")
        expect(child.remote).to eq("root@host")
        expect(child.send_compressed).to eq(true)
      end
    end

    it "rejects [[zfs.\"dataset\"]] array-of-tables syntax in TOML" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-send.toml"), <<~TOML)
          [[zfs."pool/zfs/zfs2"]]
          send = true
          destination = "otherpool"
          remote = "root@host"
        TOML

        expect(ZfsMgmt.logger).to receive(:error).with(/invalid configuration.*pool\/zfs\/zfs2.*is not an object/)
        expect { described_class.load_dir(dir) }.to raise_error(
          ZfsMgmt::ConfigError,
          /invalid configuration.*pool\/zfs\/zfs2.*is not an object/
        )
      end

      cfg = described_class.from_hash(
        "zfs" => {
          "pool/zfs/zfs2" => [{"send" => true}]
        }
      )
      expect(cfg).not_to be_valid
      expect(cfg.errors[:zfs].join).to include("pool/zfs/zfs2")
      expect(cfg.errors[:zfs].join).to include("is not an object")
    end

    it "loads per-zfs excludes and [zfs.\"dataset\".overrides] from TOML files and rejects [[zfs.\"dataset\".overrides]]" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-per-zfs.toml"), <<~TOML)
          excludes = ["mountpoint"]

          [overrides]
          canmount = "noauto"
          readonly = "on"

          [zfs."pool/zfs"]
          excludes = ["sharenfs"]

          [zfs."pool/zfs".overrides]
          compression = "lz4"

          [zfs."pool/zfs/sub"]
          excludes = ["**sharenfs", "quota"]

          [zfs."pool/zfs/sub".overrides]
          canmount = "**"
          atime = "off"
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.zfs["pool/zfs"].excludes).to eq(["sharenfs"])
        expect(cfg.zfs["pool/zfs"].overrides).to eq({"compression" => "lz4"})
        expect(cfg.zfs["pool/zfs/sub"].excludes).to eq(["**sharenfs", "quota"])
        expect(cfg.zfs["pool/zfs/sub"].overrides).to eq({
          "compression" => "lz4",
          "canmount" => "**",
          "atime" => "off"
        })
      end

      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-bad.toml"), <<~TOML)
          [zfs."pool/zfs/zfs2"]
          send = true

          [[zfs."pool/zfs/zfs2".overrides]]
          stuff = "nonsense"
        TOML

        expect(ZfsMgmt.logger).to receive(:error).with(/invalid configuration.*pool\/zfs\/zfs2.*overrides.*is not an object/)
        expect { described_class.load_dir(dir) }.to raise_error(
          ZfsMgmt::ConfigError,
          /invalid configuration.*pool\/zfs\/zfs2.*overrides.*is not an object/
        )
      end

      bad_per_zfs_excl = described_class.from_hash("zfs" => {"pool/ds" => {"excludes" => "mountpoint"}})
      expect(bad_per_zfs_excl).not_to be_valid
      expect(bad_per_zfs_excl.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/excludes")

      bad_per_zfs_ovr = described_class.from_hash("zfs" => {"pool/ds" => {"overrides" => {"canmount" => 123}}})
      expect(bad_per_zfs_ovr).not_to be_valid
      expect(bad_per_zfs_ovr.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/overrides/canmount")

      bad_dest_int = described_class.from_hash("zfs" => {"pool/ds" => {"destination" => 123}})
      expect(bad_dest_int).not_to be_valid
      expect(bad_dest_int.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/destination")

      bad_dest_arr = described_class.from_hash("zfs" => {"pool/ds" => {"destination" => ["backup/a", 456]}})
      expect(bad_dest_arr).not_to be_valid
      expect(bad_dest_arr.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/destination")

      bad_src_int = described_class.from_hash("zfs" => {"pool/ds" => {"source" => 123}})
      expect(bad_src_int).not_to be_valid
      expect(bad_src_int.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/source")

      bad_src_arr = described_class.from_hash("zfs" => {"pool/ds" => {"source" => ["tank/a"]}})
      expect(bad_src_arr).not_to be_valid
      expect(bad_src_arr.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/source")
    end

    it "supports recv and source in TOML config including inheritance and [user@]host:path syntax" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-recv.toml"), <<~TOML)
          [zfs."backup/prod"]
          source = "zfs_send@prod.example.com:tank/prod"

          [zfs."backup/prod/data"]
          recv = true

          [zfs."backup/prod/only"]
          recv = "local"

          [zfs."backup/prod/only/child"]
          manage = true
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid

        expect(cfg.zfs["backup/prod"].source).to eq("zfs_send@prod.example.com:tank/prod")

        data = cfg.zfs["backup/prod/data"]
        expect(data.recv_enabled).to eq(true)
        expect(data.source).to eq("zfs_send@prod.example.com:tank/prod/data")
        expect(data.source_remote).to eq("zfs_send@prod.example.com")
        expect(data.source_path).to eq("tank/prod/data")

        expect(cfg.zfs["backup/prod/only"].recv_enabled).to eq(true)
        expect(cfg.zfs["backup/prod/only/child"].recv_enabled).to eq(false)
        expect(cfg.zfs["backup/prod/only/child"].source).to eq("zfs_send@prod.example.com:tank/prod/only/child")
      end
    end

    it "supports array destinations in TOML config including inheritance and child override" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-multi.toml"), <<~TOML)
          [zfs."pool/a"]
          send = true
          destination = ["backup/a", "zfs_recv@drhost:offsite/a"]

          [zfs."pool/a/child"]
          send = true

          [zfs."pool/a/override"]
          send = true
          destination = "single/dest"
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.zfs["pool/a"].destinations).to eq(["backup/a/a", "zfs_recv@drhost:offsite/a/a"])
        expect(cfg.zfs["pool/a/child"].destinations).to eq(["backup/a/a/child", "zfs_recv@drhost:offsite/a/a/child"])
        expect(cfg.zfs["pool/a/override"].destinations).to eq(["single/dest/override"])
      end
    end

    it "supports host:path and user@host:path in destination and warns on deprecated remote" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-dest.toml"), <<~TOML)
          [zfs."pool/a"]
          destination = "backuphost:tank/dest"

          [zfs."pool/b"]
          destination = "zfs_recv@backuphost:tank/dest"

          [zfs."pool/c"]
          remote = "old@host"
          destination = "tank/dest"

          [zfs."pool/d"]
          remote = "old@host"
          destination = "new@host:tank/dest"
        TOML

        expect(ZfsMgmt.logger).to receive(:warn).with(/remote option is deprecated \(pool\/c\)/)
        expect(ZfsMgmt.logger).to receive(:warn).with(/remote option is deprecated \(pool\/d\)/)

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid

        expect(cfg.zfs["pool/a"].destination).to eq("backuphost:tank/dest/a")
        expect(cfg.zfs["pool/a"].destination_remote).to eq("backuphost")
        expect(cfg.zfs["pool/a"].destination_path).to eq("tank/dest/a")

        expect(cfg.zfs["pool/b"].destination).to eq("zfs_recv@backuphost:tank/dest/b")
        expect(cfg.zfs["pool/b"].destination_remote).to eq("zfs_recv@backuphost")
        expect(cfg.zfs["pool/b"].destination_path).to eq("tank/dest/b")

        expect(cfg.zfs["pool/c"].destination).to eq("old@host:tank/dest/c")
        expect(cfg.zfs["pool/d"].destination).to eq("new@host:tank/dest/d")
      end
    end

    it "raises ConfigError and logs an error on invalid TOML syntax" do
      Dir.mktmpdir do |dir|
        bad_path = File.join(dir, "00-broken.toml")
        File.write(bad_path, "excludes = [unclosed")

        expect(ZfsMgmt.logger).to receive(:error).with(/failed to parse config file/)
        expect { described_class.load_dir(dir) }.to raise_error(ZfsMgmt::ConfigError, /failed to parse config file/)
      end
    end

    it "raises ConfigError and logs an error when merged config fails validation" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "00-invalid.toml"), <<~TOML)
          [zfs."pool/bad"]
          policy = "not-a-policy"
        TOML

        expect(ZfsMgmt.logger).to receive(:error).with(/invalid configuration/)
        expect { described_class.load_dir(dir) }.to raise_error(ZfsMgmt::ConfigError, /invalid configuration/)
      end
    end

    it "warns and invalidates unknown top-level and per-dataset config keys" do
      expect(ZfsMgmt.logger).to receive(:warn).with("unknown config key 'bogus_top'")
      expect(ZfsMgmt.logger).to receive(:warn).with("unknown config property 'snaphsot' on pool/ds")

      cfg = described_class.from_hash(
        "bogus_top" => true,
        "zfs" => {
          "pool/ds" => {
            "manage" => true,
            "snaphsot" => true
          }
        }
      )
      expect(cfg).not_to be_valid
      expect(cfg.errors[:base].join).to include("/bogus_top", "disallowed additional property")
      expect(cfg.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/snaphsot", "disallowed additional property")
    end
  end

  describe "#zfs_props_for manual inheritance" do
    it "propagates ancestor properties down to children and grandchildren with @source metadata" do
      cfg = described_class.from_hash(
        "zfs" => {
          "pool" => {
            "manage" => true,
            "policy" => "30d",
            "destination" => "backup/dest",
            "remote" => "root@drhost"
          },
          "pool/a" => {
            "policy" => "7d",
            "send" => true
          }
        }
      )

      child_props = cfg.zfs_props_for("pool/a")
      expect(child_props["zfsmgmt:manage"]).to eq("true")
      expect(child_props["zfsmgmt:manage@source"]).to eq("inherited from pool")
      expect(child_props["zfsmgmt:policy"]).to eq("7d")
      expect(child_props["zfsmgmt:policy@source"]).to eq("local")
      expect(child_props["zfsmgmt:destination"]).to eq("backup/dest")
      expect(child_props["zfsmgmt:destination@source"]).to eq("inherited from pool")
      expect(child_props["zfsmgmt:send"]).to eq("true")
      expect(child_props["zfsmgmt:send@source"]).to eq("local")

      grandchild_props = cfg.zfs_props_for("pool/a/b")
      expect(grandchild_props["zfsmgmt:policy"]).to eq("7d")
      expect(grandchild_props["zfsmgmt:policy@source"]).to eq("inherited from pool/a")
      expect(grandchild_props["zfsmgmt:destination@source"]).to eq("inherited from pool")

      grandchild = ZfsMgmt::Zfs.from_zfs_props("pool/a/b", grandchild_props)
      expect(grandchild.destination).to eq("root@drhost:backup/dest/pool/a/b")
      expect(grandchild.destination_path).to eq("backup/dest/pool/a/b")
      expect(grandchild.destination_remote).to eq("root@drhost")
      expect(grandchild.manage).to eq(true)
      expect(grandchild.send_enabled).to eq(true)
    end

    it "handles source-sensitive properties (send=local, send_replicate, snapshot=recursive/local) like ZFS" do
      cfg = described_class.from_hash(
        "zfs" => {
          "pool/rep" => {
            "send" => true,
            "send_replicate" => true,
            "snapshot" => "recursive"
          },
          "pool/only" => {
            "send" => "local",
            "snapshot" => "local"
          }
        }
      )

      rep_parent = ZfsMgmt::Zfs.from_zfs_props("pool/rep", cfg.zfs_props_for("pool/rep"))
      expect(rep_parent.send_enabled).to eq(true)
      expect(rep_parent.send_replicate).to eq(true)
      expect(rep_parent.snapshot).to eq(true)
      expect(rep_parent.snapshot_recursive).to eq(true)

      rep_child = ZfsMgmt::Zfs.from_zfs_props("pool/rep/sub", cfg.zfs_props_for("pool/rep/sub"))
      expect(rep_child.send_enabled).to eq(false)
      expect(rep_child.send_replicate).to eq(false)
      expect(rep_child.snapshot).to eq(false)
      expect(rep_child.snapshot_recursive).to eq(false)

      only_parent = ZfsMgmt::Zfs.from_zfs_props("pool/only", cfg.zfs_props_for("pool/only"))
      expect(only_parent.send_enabled).to eq(true)
      expect(only_parent.snapshot).to eq(true)
      expect(only_parent.snapshot_recursive).to eq(false)

      only_child = ZfsMgmt::Zfs.from_zfs_props("pool/only/sub", cfg.zfs_props_for("pool/only/sub"))
      expect(only_child.send_enabled).to eq(false)
      expect(only_child.snapshot).to eq(false)
    end

    it "only emits explicitly configured properties so unspecified defaults do not clobber ZFS user properties" do
      cfg = described_class.from_hash(
        "zfs" => {
          "pool/ds" => {
            "remote" => "root@config-host"
          }
        }
      )

      props = cfg.zfs_props_for("pool/ds")
      expect(props).to eq({
        "zfsmgmt:remote" => "root@config-host",
        "zfsmgmt:remote@source" => "local"
      })
    end

    it "merges per-dataset excludes and overrides down the hierarchy while preserving knockout markers" do
      cfg = described_class.from_hash(
        "zfs" => {
          "pool" => {
            "excludes" => %w[mountpoint sharenfs],
            "overrides" => {"canmount" => "noauto", "readonly" => "on"}
          },
          "pool/child" => {
            "excludes" => %w[**sharenfs quota],
            "overrides" => {"readonly" => "**", "compression" => "zstd"}
          }
        }
      )

      expect(cfg.zfs_excludes_layers_for("pool/child/grand")).to eq([
        %w[mountpoint sharenfs],
        %w[**sharenfs quota]
      ])
      expect(cfg.zfs_overrides_layers_for("pool/child/grand")).to eq([
        {"canmount" => "noauto", "readonly" => "on"},
        {"readonly" => "**", "compression" => "zstd"}
      ])

      props = cfg.zfs_props_for("pool/child/grand")
      expect(props["zfsmgmt:excludes"]).to eq(%w[mountpoint **sharenfs quota])
      expect(props["zfsmgmt:excludes@source"]).to eq("inherited from pool/child")
      expect(props["zfsmgmt:overrides"]).to eq({
        "canmount" => "noauto",
        "readonly" => "**",
        "compression" => "zstd"
      })
      expect(props["zfsmgmt:overrides@source"]).to eq("inherited from pool/child")
    end

    it "loads, inherits, and validates top-level [ssh_config] and [zfs.\"dataset\".ssh_config]" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-ssh.toml"), <<~TOML)
          [ssh_config]
          Compression = "on"
          ServerAliveInterval = "60"

          [zfs."pool/zfs"]
          [zfs."pool/zfs".ssh_config]
          ConnectTimeout = "15"

          [zfs."pool/zfs/zfs2"]
          [zfs."pool/zfs/zfs2".ssh_config]
          BatchMode = "no"
          Compression = "yes"
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.ssh_config).to eq({
          "Compression" => "on",
          "ServerAliveInterval" => "60"
        })
        expect(cfg.zfs["pool/zfs"].ssh_config).to eq({"ConnectTimeout" => "15"})
        expect(cfg.zfs["pool/zfs/zfs2"].ssh_config).to eq({
          "ConnectTimeout" => "15",
          "BatchMode" => "no",
          "Compression" => "yes"
        })
        expect(cfg.zfs_ssh_config_layers_for("pool/zfs/zfs2/sub")).to eq([
          {"ConnectTimeout" => "15"},
          {"BatchMode" => "no", "Compression" => "yes"}
        ])
      end

      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-bad-ssh.toml"), <<~TOML)
          [zfs."pool/zfs/zfs2"]
          [[zfs."pool/zfs/zfs2".ssh_config]]
          BatchMode = "no"
        TOML

        expect(ZfsMgmt.logger).to receive(:error).with(/invalid configuration.*pool\/zfs\/zfs2.*ssh_config.*is not an object/)
        expect { described_class.load_dir(dir) }.to raise_error(
          ZfsMgmt::ConfigError,
          /invalid configuration.*pool\/zfs\/zfs2.*ssh_config.*is not an object/
        )
      end

      bad_per_zfs_ssh = described_class.from_hash("zfs" => {"pool/ds" => {"ssh_config" => {"ConnectTimeout" => 10}}})
      expect(bad_per_zfs_ssh).not_to be_valid
      expect(bad_per_zfs_ssh.errors[:zfs].join).to include("pool/ds:", "/zfs/pool~1ds/ssh_config/ConnectTimeout")
    end

    it "loads and merges top-level and per-dataset mbuffer and mbuffer_size options with inheritance" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "00-base.toml"), <<~TOML)
          mbuffer = true
          mbuffer_size = "256M"

          [zfs."pool"]
          mbuffer = false
          mbuffer_size = "512M"

          [zfs."pool/child"]
          mbuffer = true
        TOML

        File.write(File.join(dir, "50-local.toml"), <<~TOML)
          mbuffer = false
          mbuffer_size = "128M"

          [zfs."pool/child"]
          mbuffer_size = "1G"
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.mbuffer).to eq(false)
        expect(cfg.mbuffer_size).to eq("128M")
        expect(cfg.zfs["pool"].mbuffer).to eq(false)
        expect(cfg.zfs["pool"].mbuffer_size).to eq("512M")
        expect(cfg.zfs["pool/child"].mbuffer).to eq(true)
        expect(cfg.zfs["pool/child"].mbuffer_size).to eq("1G")

        grandchild = ZfsMgmt::Zfs.from_zfs_props("pool/child/grand", cfg.zfs_props_for("pool/child/grand"))
        expect(grandchild.mbuffer).to eq(true)
        expect(grandchild.mbuffer_size).to eq("1G")
      end
    end

    it "loads and merges top-level and per-dataset hold and hold_tag options with inheritance" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "00-base.toml"), <<~TOML)
          hold = false
          hold_tag = "base_hold"

          [zfs."pool"]
          hold = true
          hold_tag = "pool_hold"

          [zfs."pool/child"]
          hold = false
        TOML

        File.write(File.join(dir, "50-local.toml"), <<~TOML)
          hold = true
          hold_tag = "top_hold"

          [zfs."pool/child"]
          hold = true
          hold_tag = "child_hold"
        TOML

        cfg = described_class.load_dir(dir)
        expect(cfg).to be_valid
        expect(cfg.hold).to eq(true)
        expect(cfg.hold_tag).to eq("top_hold")
        expect(cfg.zfs["pool"].hold).to eq(true)
        expect(cfg.zfs["pool"].hold_tag).to eq("pool_hold")
        expect(cfg.zfs["pool/child"].hold).to eq(true)
        expect(cfg.zfs["pool/child"].hold_tag).to eq("child_hold")

        grandchild = ZfsMgmt::Zfs.from_zfs_props("pool/child/grand", cfg.zfs_props_for("pool/child/grand"))
        expect(grandchild.hold).to eq(true)
        expect(grandchild.hold_tag).to eq("child_hold")
      end
    end

    it "rejects hold and send_holds enabled together directly, via dataset inheritance, or via top-level hold" do
      same_ds = described_class.from_hash("zfs" => {"pool/ds" => {"hold" => true, "send_holds" => true}})
      expect(same_ds).not_to be_valid
      expect(same_ds.errors[:zfs].join).to include("pool/ds:")

      inherited_ds = described_class.from_hash(
        "zfs" => {
          "pool" => {"hold" => true},
          "pool/ds" => {"send_holds" => true}
        }
      )
      expect(inherited_ds).not_to be_valid
      expect(inherited_ds.errors[:zfs].join).to include("pool/ds: hold and send_holds cannot both be enabled")

      top_conflict = described_class.from_hash(
        "hold" => true,
        "zfs" => {"pool/ds" => {"send_holds" => true}}
      )
      expect(top_conflict).not_to be_valid
      expect(top_conflict.errors[:zfs].join).to include("pool/ds: hold and send_holds cannot both be enabled")

      top_opt_out = described_class.from_hash(
        "hold" => true,
        "zfs" => {"pool/ds" => {"hold" => false, "send_holds" => true}}
      )
      expect(top_opt_out).to be_valid
    end
  end

  describe "examples/config.toml" do
    it "parses cleanly without warnings and produces a valid Config" do
      sample_path = File.expand_path("../examples/config.toml", __dir__)
      expect(ZfsMgmt.logger).not_to receive(:warn)

      cfg = described_class.load_files([sample_path])
      expect(cfg).to be_valid
      expect(cfg.mbuffer).to eq(true)
      expect(cfg.mbuffer_size).to eq("512M")
      expect(cfg.hold).to eq(false)
      expect(cfg.hold_tag).to eq("zfsmgmt")
      expect(cfg.excludes).to eq(%w[mountpoint sharenfs sharesmb])
      expect(cfg.overrides).to eq({"canmount" => "noauto", "readonly" => "on"})
      expect(cfg.override_options).to eq(["canmount=noauto", "readonly=on"])
      expect(cfg.ssh_config).to eq({"Compression" => "yes"})
      expect(cfg.zfs.keys).to match_array(%w[tank tank/data tank/archive backup/prod backup/prod/data])
      expect(cfg.zfs["backup/prod"].source).to eq("zfs_send@prod.example.com:tank/prod")
      expect(cfg.zfs["backup/prod/data"].recv_enabled).to eq(true)
      expect(cfg.zfs["backup/prod/data"].source).to eq("zfs_send@prod.example.com:tank/prod/data")
      expect(cfg.zfs["tank"].policy).to eq("10y6m4w30d24h")
      expect(cfg.zfs["tank/data"].send_enabled).to eq(true)
      expect(cfg.zfs["tank/data"].manage).to eq(true)
      expect(cfg.zfs["tank/data"].destination).to eq("zfs_recv@backup.example.com:backup/tank/data")
      expect(cfg.zfs["tank/data"].destination_remote).to eq("zfs_recv@backup.example.com")
      expect(cfg.zfs["tank/data"].destination_path).to eq("backup/tank/data")
      expect(cfg.zfs["tank/data"].mbuffer_size).to eq("1G")
      expect(cfg.zfs["tank/data"].hold).to eq(true)
      expect(cfg.zfs["tank/data"].hold_tag).to eq("backup_hold")
      expect(cfg.zfs["tank/data"].excludes).to eq(["quota"])
      expect(cfg.zfs["tank/data"].overrides).to eq({"canmount" => "**", "compression" => "zstd"})
      expect(cfg.zfs["tank/data"].override_options).to eq(["compression=zstd"])
      expect(cfg.zfs["tank/data"].ssh_config).to eq({"ConnectTimeout" => "30"})
      expect(cfg.zfs["tank/archive"].mbuffer).to eq(false)
      expect(cfg.zfs["tank/archive"].destinations).to eq([
        "backup/archive/archive",
        "zfs_recv@offsite.example.com:offsite/archive/archive"
      ])
      expect(cfg.zfs["tank/archive"].restic_backup).to eq(true)
      expect(cfg.zfs["tank/archive"].snapshot_recursive).to eq(true)
    end
  end

  describe ".config_json_schema and schema/config.schema.json" do
    it "produces a draft-07 schema tailored for TOML config validation" do
      schema = described_class.config_json_schema
      expect(schema["$schema"]).to eq("http://json-schema.org/draft-07/schema#")
      expect(schema["$id"]).to eq("https://raw.githubusercontent.com/aranc23/zfs_mgmt/master/schema/config.schema.json")

      zfs_schema = schema.dig("properties", "zfs", "additionalProperties")
      expect(zfs_schema).to be_a(Hash)
      expect(zfs_schema["required"]).to be_nil

      snapshot_schema = zfs_schema.dig("properties", "snapshot")
      expect(snapshot_schema["oneOf"]).to eq([
        {"type" => "boolean"},
        {"type" => "string", "enum" => %w[recursive local]}
      ])

      send_schema = zfs_schema.dig("properties", "send")
      expect(send_schema["oneOf"]).to eq([
        {"type" => "boolean"},
        {"type" => "string", "enum" => %w[local]}
      ])

      dest_schema = zfs_schema.dig("properties", "destination")
      expect(dest_schema["oneOf"]).to eq([
        {"type" => "string"},
        {"type" => "array", "items" => {"type" => "string"}}
      ])

      recv_schema = zfs_schema.dig("properties", "recv")
      expect(recv_schema["oneOf"]).to eq([
        {"type" => "boolean"},
        {"type" => "string", "enum" => %w[local]}
      ])

      expect(zfs_schema.dig("properties", "source", "type")).to eq("string")
    end

    it "matches the committed schema/config.schema.json file" do
      schema_path = File.expand_path("../schema/config.schema.json", __dir__)
      expect(File).to exist(schema_path)
      expect(described_class.schema_path).to eq(schema_path)

      parsed = JSON.parse(File.read(schema_path))
      expect(parsed).to eq(described_class.config_json_schema)
    end

    it "exposes the bundled schema via zfsmgr schema and zfsmgr schema --path" do
      require "open3"
      require "rbconfig"

      lib_dir = File.expand_path("../lib", __dir__)
      zfsmgr_bin = File.expand_path("../bin/zfsmgr", __dir__)

      path_out, path_err, path_status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "schema", "--path")
      expect(path_status.success?).to eq(true), "stderr: #{path_err}"
      expect(path_out.strip).to eq(described_class.schema_path)

      schema_out, schema_err, schema_status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "schema")
      expect(schema_status.success?).to eq(true), "stderr: #{schema_err}"
      expect(JSON.parse(schema_out)).to eq(described_class.config_json_schema)
    end

    it "generates the schema via the rake schema:generate task" do
      require "rake"
      rake = Rake::Application.new
      Rake.application = rake
      load File.expand_path("../Rakefile", __dir__)

      Dir.mktmpdir do |dir|
        out = File.join(dir, "config.schema.json")
        expect { rake["schema:generate"].invoke(out) }.to output(/Wrote JSON schema to #{Regexp.escape(out)}/).to_stdout
        expect(JSON.parse(File.read(out))).to eq(described_class.config_json_schema)
      end
    ensure
      Rake.application = nil
    end
  end

  describe ".validate_file, ZfsMgmt.validate_config, and zfsmgr config validate" do
    let(:lib_dir) { File.expand_path("../lib", __dir__) }
    let(:zfsmgr_bin) { File.expand_path("../bin/zfsmgr", __dir__) }

    it "validates valid, comment-only, invalid-TOML, invalid-schema, and missing files via .validate_file" do
      Dir.mktmpdir do |dir|
        valid_path = File.join(dir, "valid.toml")
        File.write(valid_path, <<~TOML)
          mbuffer = true
          [zfs."tank/data"]
          manage = true
          policy = "7d"
        TOML
        expect(described_class.validate_file(valid_path)).to eq({
          path: valid_path,
          valid: true,
          error: nil
        })

        comments_only = File.join(dir, "comments.toml")
        File.write(comments_only, "# Managed by Puppet\n")
        expect(described_class.validate_file(comments_only)).to eq({
          path: comments_only,
          valid: true,
          error: nil
        })

        bad_toml = File.join(dir, "bad_syntax.toml")
        File.write(bad_toml, "mbuffer = [unterminated\n")
        res_syntax = described_class.validate_file(bad_toml)
        expect(res_syntax[:valid]).to eq(false)
        expect(res_syntax[:error]).to match(/failed to parse config file/)

        bad_schema = File.join(dir, "bad_schema.toml")
        File.write(bad_schema, <<~TOML)
          [zfs."tank/data"]
          strategy = "bogus"
        TOML
        res_schema = described_class.validate_file(bad_schema)
        expect(res_schema[:valid]).to eq(false)
        expect(res_schema[:error]).to match(/invalid configuration/)

        missing_path = File.join(dir, "does_not_exist.toml")
        res_missing = described_class.validate_file(missing_path)
        expect(res_missing[:valid]).to eq(false)
        expect(res_missing[:error]).to match(/failed to read config file/)
      end
    end

    it "validates explicit files (including non-.toml temp paths) and --all directories via ZfsMgmt.validate_config" do
      require "stringio"

      Dir.mktmpdir do |dir|
        temp_no_ext = File.join(dir, "50-puppet.toml20261128-1234-abc")
        File.write(temp_no_ext, "mbuffer = false\n")

        valid_toml = File.join(dir, "00-base.toml")
        File.write(valid_toml, "mbuffer = true\n")

        invalid_toml = File.join(dir, "10-broken.toml")
        File.write(invalid_toml, "mbuffer = \"yes\"\n")

        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(files: [temp_no_ext], out: out, err: err)).to eq(true)
        expect(out.string).to include("OK: #{temp_no_ext}")
        expect(err.string).to eq("")

        # Continues validating remaining files when one fails
        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(files: [invalid_toml, temp_no_ext], out: out, err: err)).to eq(false)
        expect(err.string).to include("INVALID: #{invalid_toml}")
        expect(out.string).to include("OK: #{temp_no_ext}")

        # Quiet mode suppresses all stdout/stderr output
        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(files: [invalid_toml], quiet: true, out: out, err: err)).to eq(false)
        expect(out.string).to eq("")
        expect(err.string).to eq("")

        # --all validates all *.toml files in config_dir
        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(all: true, config_dir: dir, out: out, err: err)).to eq(false)
        expect(out.string).to include("OK: #{valid_toml}")
        expect(err.string).to include("INVALID: #{invalid_toml}")

        File.delete(invalid_toml)
        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(all: true, config_dir: dir, out: out, err: err)).to eq(true)
        expect(out.string).to include("OK: #{valid_toml}")

        # Neither files nor --all returns false
        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(out: out, err: err)).to eq(false)
        expect(err.string).to include("specify one or more config files or --all")
      end

      Dir.mktmpdir do |empty_dir|
        out = StringIO.new
        err = StringIO.new
        expect(ZfsMgmt.validate_config(all: true, config_dir: empty_dir, out: out, err: err)).to eq(true)
        expect(out.string).to include("No config files found")
      end
    end

    it "runs zfsmgr config validate CLI with expected exit codes and --quiet/--loglevel none/--all behavior" do
      require "open3"
      require "rbconfig"

      Dir.mktmpdir do |dir|
        valid_temp = File.join(dir, "puppet-tmp-file")
        File.write(valid_temp, <<~TOML)
          mbuffer = true
          [zfs."tank/data"]
          send = true
          destination = "backup/tank"
        TOML

        invalid_file = File.join(dir, "50-invalid.toml")
        File.write(invalid_file, "[[zfs.\"tank/data\"]]\nsend = true\n")

        out, err, status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "config", "validate", valid_temp)
        expect(status.exitstatus).to eq(0), "stderr: #{err}"
        expect(out).to include("OK: #{valid_temp}")

        _, err, status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "config", "validate", invalid_file)
        expect(status.exitstatus).to eq(1)
        expect(err).to include("INVALID: #{invalid_file}")

        out, err, status = Open3.capture3(
          RbConfig.ruby, "-I", lib_dir, zfsmgr_bin,
          "config", "validate", "--quiet", "--loglevel", "none", valid_temp
        )
        expect(status.exitstatus).to eq(0)
        expect(out).to eq("")
        expect(err).to eq("")

        out, err, status = Open3.capture3(
          RbConfig.ruby, "-I", lib_dir, zfsmgr_bin,
          "config", "validate", "--quiet", "--loglevel", "none", invalid_file
        )
        expect(status.exitstatus).to eq(1)
        expect(out).to eq("")
        expect(err).to eq("")

        # --all with invalid file fails; after removing invalid file, --all passes
        out, err, status = Open3.capture3(
          RbConfig.ruby, "-I", lib_dir, zfsmgr_bin,
          "config", "validate", "--all", "--quiet", "--loglevel", "none", "--config-dir", dir
        )
        expect(status.exitstatus).to eq(1)
        expect(out).to eq("")
        expect(err).to eq("")

        File.delete(invalid_file)
        File.write(File.join(dir, "10-valid.toml"), "mbuffer = false\n")

        out, err, status = Open3.capture3(
          RbConfig.ruby, "-I", lib_dir, zfsmgr_bin,
          "config", "validate", "--all", "--config-dir", dir
        )
        expect(status.exitstatus).to eq(0), "stderr: #{err}"
        expect(out).to include("OK: #{File.join(dir, "10-valid.toml")}")

        # No files and no --all fails
        _out, _err, status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "config", "validate")
        expect(status.exitstatus).to eq(1)
      end
    end

    it "rejects unknown top-level/per-dataset keys and per-dataset schema violations matching schema/config.schema.json" do
      require "open3"
      require "rbconfig"

      example_path = File.expand_path("../examples/config.toml", __dir__)
      expect(described_class.validate_file(example_path)).to eq({
        path: example_path,
        valid: true,
        error: nil
      })

      Dir.mktmpdir do |dir|
        # Issue #62 exact reproduction: ["data/stuff"] instead of [zfs."data/stuff"]
        repro_path = File.join(dir, "50-puppet.toml")
        File.write(repro_path, <<~TOML)
          ["data/stuff"]
          recv = false
          send = false
        TOML
        res_repro = described_class.validate_file(repro_path)
        expect(res_repro[:valid]).to eq(false)
        expect(res_repro[:error]).to match(/data~1stuff.*disallowed additional property/)

        out, err, status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "config", "validate", repro_path)
        expect(status.exitstatus).to eq(1)
        expect(err).to include("disallowed additional property")
        expect(out).to eq("")

        out, err, status = Open3.capture3(
          RbConfig.ruby, "-I", lib_dir, zfsmgr_bin,
          "config", "validate", "--quiet", "--loglevel", "none", repro_path
        )
        expect(status.exitstatus).to eq(1)
        expect(out).to eq("")
        expect(err).to eq("")

        # Unknown top-level scalar key
        unknown_top = File.join(dir, "unknown_top.toml")
        File.write(unknown_top, "bogus = true\n")
        expect(described_class.validate_file(unknown_top)[:valid]).to eq(false)
        expect(described_class.validate_file(unknown_top)[:error]).to match(/\/bogus.*disallowed additional property/)

        # Unknown per-dataset property (typo)
        unknown_zfs_prop = File.join(dir, "unknown_zfs_prop.toml")
        File.write(unknown_zfs_prop, <<~TOML)
          [zfs."data/stuff"]
          snaphsot = true
        TOML
        res_typo = described_class.validate_file(unknown_zfs_prop)
        expect(res_typo[:valid]).to eq(false)
        expect(res_typo[:error]).to match(/\/zfs\/data~1stuff\/snaphsot.*disallowed additional property/)

        # Per-dataset schema type, oneOf, pattern, and nested object violations
        invalid_cases = {
          "manage_str.toml" => ["[zfs.\"data/stuff\"]\nmanage = \"true\"\n", /\/zfs\/data~1stuff\/manage.*is not a boolean/],
          "send_bogus.toml" => ["[zfs.\"data/stuff\"]\nsend = \"bogus\"\n", /\/zfs\/data~1stuff\/send/],
          "recv_int.toml" => ["[zfs.\"data/stuff\"]\nrecv = 123\n", /\/zfs\/data~1stuff\/recv/],
          "snapshot_bad.toml" => ["[zfs.\"data/stuff\"]\nsnapshot = \"invalid\"\n", /\/zfs\/data~1stuff\/snapshot/],
          "policy_multiline.toml" => ["[zfs.\"data/stuff\"]\npolicy = \"7d\\nbogus\"\n", /\/zfs\/data~1stuff\/policy.*does not match pattern/],
          "dest_int_arr.toml" => ["[zfs.\"data/stuff\"]\ndestination = [123]\n", /\/zfs\/data~1stuff\/destination/],
          "override_int.toml" => ["[zfs.\"data/stuff\".overrides]\ncanmount = 123\n", /\/zfs\/data~1stuff\/overrides\/canmount.*is not a string/]
        }

        invalid_cases.each do |filename, (content, pattern)|
          p = File.join(dir, filename)
          File.write(p, content)
          res = described_class.validate_file(p)
          expect(res[:valid]).to eq(false), "expected #{filename} to fail validation"
          expect(res[:error]).to match(pattern), "expected #{filename} error #{res[:error].inspect} to match #{pattern}"
        end
      end
    end
  end

  describe "ZfsMgmt.config_show and zfsmgr config show" do
    let(:lib_dir) { File.expand_path("../lib", __dir__) }
    let(:zfsmgr_bin) { File.expand_path("../bin/zfsmgr", __dir__) }

    it "shows derived per-dataset configuration with source and origin provenance in table format" do
      require "stringio"

      Dir.mktmpdir do |dir|
        base_file = File.join(dir, "00-base.toml")
        local_file = File.join(dir, "50-local.toml")

        File.write(base_file, <<~TOML)
          mbuffer_size = "512M"
          excludes = ["mountpoint"]

          [overrides]
          canmount = "noauto"

          [ssh_config]
          Compression = "yes"
        TOML

        File.write(local_file, <<~TOML)
          [zfs."tank"]
          manage = true
          snapshot = "recursive"

          [zfs."tank/data"]
          send = true
          destination = ["backup/tank", "zfs_recv@dr.example.com:offsite/tank"]
          excludes = ["quota"]

          [zfs."tank/data".overrides]
          compression = "zstd"

          [zfs."tank/rep"]
          send_replicate = true
          destination = "backup/rep"

          [zfs."backup/pull"]
          recv = true
          source = "prod:tank/pull"
        TOML

        ZfsMgmt.config = described_class.load_dir(dir)

        local_datasets = {
          "tank" => {
            "type" => "filesystem",
            "zfsmgmt:policy" => "7d",
            "zfsmgmt:policy@source" => "local"
          },
          "tank/data" => {
            "type" => "filesystem",
            "zfsmgmt:policy" => "7d",
            "zfsmgmt:policy@source" => "inherited from tank",
            "zfsmgmt:overrides" => "readonly=on",
            "zfsmgmt:overrides@source" => "local"
          },
          "tank/rep" => {
            "type" => "filesystem"
          },
          "tank/rep/child" => {
            "type" => "filesystem",
            "zfsmgmt:send" => "true",
            "zfsmgmt:send@source" => "local"
          }
        }

        out = StringIO.new
        ZfsMgmt.config_show(local_datasets: local_datasets, out: out)
        output = out.string

        expect(output).to include("tank/data")
        expect(output).to include("backup/pull")
        pull_entry = ZfsMgmt.derived_config_for("backup/pull", {})
        pull_source_row = pull_entry[:properties].find { |r| r[:property] == "source" }
        expect(pull_source_row[:value]).to eq("prod:tank/pull")
        expect(output).to include("| property")
        expect(output).to include("| manage")
        expect(output).to include("| true")
        expect(output).to include("| inherited from tank")
        expect(output).to include(local_file)
        expect(output).to include(base_file)
        expect(output).to include("| policy")
        expect(output).to include("| zfs property")
        expect(output).to include("| mbuffer_size")
        expect(output).to include("| 512M")
        expect(output).to include("| top-level")
        expect(output).to include("| recv_state")
        expect(output).to include("| default")
        expect(output).to include("mountpoint, quota")
        expect(output).to include("readonly=on, canmount=noauto, compression=zstd")
        expect(output).to include("BatchMode=yes, Compression=yes")
        expect(output).to include("backup/tank/data, zfs_recv@dr.example.com:offsite/tank/data")

        # Inherited send_replicate disables send on descendants
        child_entry = ZfsMgmt.derived_config_for("tank/rep/child", local_datasets["tank/rep/child"])
        send_row = child_entry[:properties].find { |r| r[:property] == "send" }
        expect(send_row[:value]).to eq(false)
        expect(send_row[:source]).to eq("inherited from tank/rep (send_replicate)")
        expect(send_row[:origin]).to eq(local_file)
      end
    end

    it "supports --filter and --all options" do
      require "stringio"

      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "10-main.toml"), <<~TOML)
          [zfs."tank/a"]
          manage = true
          policy = "7d"

          [zfs."tank/b"]
          manage = true
          policy = "30d"
        TOML
        ZfsMgmt.config = described_class.load_dir(dir)

        local_datasets = {
          "tank/a" => {"type" => "filesystem"},
          "tank/b" => {"type" => "filesystem"}
        }

        filtered_out = StringIO.new
        ZfsMgmt.config_show(filter: "^tank/a$", local_datasets: local_datasets, out: filtered_out)
        expect(filtered_out.string).to include("tank/a")
        expect(filtered_out.string).not_to include("tank/b")
        expect(filtered_out.string).not_to include("| hold")

        all_out = StringIO.new
        ZfsMgmt.config_show(filter: "^tank/a$", show_all: true, local_datasets: local_datasets, out: all_out)
        expect(all_out.string).to include("| hold")
        expect(all_out.string).to include("| send_raw")
        expect(all_out.string).to include("| hold_tag")
      end
    end

    it "renders valid TOML matching schema/config.schema.json when format is toml" do
      require "stringio"

      Dir.mktmpdir do |dir|
        File.write(File.join(dir, "00-base.toml"), <<~TOML)
          mbuffer_size = "512M"
          excludes = ["mountpoint"]

          [overrides]
          canmount = "noauto"
        TOML
        File.write(File.join(dir, "50-local.toml"), <<~TOML)
          [zfs."tank"]
          manage = true

          [zfs."tank/data"]
          send = true
          destination = ["backup/tank", "dr:offsite/tank"]

          [zfs."tank/data".overrides]
          compression = "zstd"
        TOML
        ZfsMgmt.config = described_class.load_dir(dir)

        local_datasets = {
          "tank/data" => {
            "type" => "filesystem",
            "zfsmgmt:policy" => "7d",
            "zfsmgmt:policy@source" => "inherited from tank"
          }
        }

        toml_out = StringIO.new
        ZfsMgmt.config_show(filter: "^tank/data$", format: "toml", local_datasets: local_datasets, out: toml_out)
        toml_str = toml_out.string

        expect(toml_str).to include('[zfs."tank/data"]')
        expect(toml_str).to include('[zfs."tank/data".overrides]')
        expect(toml_str).to include('[zfs."tank/data".ssh_config]')
        expect(toml_str).not_to include("inherited from")
        expect(toml_str).not_to include("00-base.toml")

        parsed = Tomlrb.parse(toml_str)
        expect(described_class.validate_schema(parsed)).to eq([])
        expect(parsed["zfs"]["tank/data"]["manage"]).to eq(true)
        expect(parsed["zfs"]["tank/data"]["policy"]).to eq("7d")
        expect(parsed["zfs"]["tank/data"]["send"]).to eq(true)
        expect(parsed["zfs"]["tank/data"]["destination"]).to eq(["backup/tank/data", "dr:offsite/tank/data"])
        expect(parsed["zfs"]["tank/data"]["excludes"]).to eq(["mountpoint"])
        expect(parsed["zfs"]["tank/data"]["overrides"]).to eq("canmount" => "noauto", "compression" => "zstd")
      end
    end

    it "dispatches `zfsmgr config show` CLI options to ZfsMgmt.config_show and appears in CLI help" do
      require "open3"
      require "rbconfig"

      allow(ZfsMgmt).to receive(:load_config)
      expect(ZfsMgmt).to receive(:config_show).with(filter: "^tank/", format: "toml", show_all: true)
      ZfsMgmt::ZfsMgr::Config.start(["show", "--filter", "^tank/", "--format", "toml", "--all"])

      help_out, help_err, help_status = Open3.capture3(RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, "help", "config")
      expect(help_status.success?).to eq(true), "stderr: #{help_err}"
      expect(help_out).to include("zfsmgr config show")
    end
  end
end
