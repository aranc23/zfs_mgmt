require "spec_helper"
require "stringio"
require "tmpdir"

RSpec.describe ZfsMgmt do
  it "has a version number" do
    expect(ZfsMgmt::VERSION).not_to be nil
  end

  describe ".snapshot_policy" do
    let(:zfs) { "tank/data" }
    let(:props) do
      {
        "zfsmgmt:policy" => "2d",
        "zfsmgmt:manage" => "true"
      }
    end

    # 4 daily snapshots, 1 day apart
    let(:t4) { Time.new(2026, 11, 17, 12, 0, 0).to_i }
    let(:t3) { Time.new(2026, 11, 16, 12, 0, 0).to_i }
    let(:t2) { Time.new(2026, 11, 15, 12, 0, 0).to_i }
    let(:t1) { Time.new(2026, 11, 14, 12, 0, 0).to_i }

    let(:snaps) do
      {
        "tank/data@snap-2026-11-17" => {"creation" => t4},
        "tank/data@snap-2026-11-16" => {"creation" => t3},
        "tank/data@snap-2026-11-15" => {"creation" => t2},
        "tank/data@snap-2026-11-14" => {"creation" => t1}
      }
    end

    let(:zfs_obj) do
      ZfsMgmt::Zfs.new(
        name: zfs,
        policy: "2d",
        manage: true,
        snapshots: snaps
      )
    end

    before do
      allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([zfs_obj])
    end

    context "when show_destroy is false" do
      it "only prints kept snapshots in the table" do
        output = capture_stdout do
          ZfsMgmt.snapshot_policy(show_destroy: false)
        end

        expect(output).to include("snap-2026-11-17")
        expect(output).to include("snap-2026-11-16")
        expect(output).not_to include("snap-2026-11-15")
        expect(output).not_to include("snap-2026-11-14")
      end
    end

    context "when show_destroy is true" do
      it "interleaves snapshots to be deleted with kept snapshots in chronological order" do
        output = capture_stdout do
          ZfsMgmt.snapshot_policy(show_destroy: true)
        end

        expect(output).to include("snap-2026-11-17")
        expect(output).to include("snap-2026-11-16")
        expect(output).to include("snap-2026-11-15")
        expect(output).to include("snap-2026-11-14")

        # Verify ordering: newest first
        pos_t4 = output.index("snap-2026-11-17")
        pos_t3 = output.index("snap-2026-11-16")
        pos_t2 = output.index("snap-2026-11-15")
        pos_t1 = output.index("snap-2026-11-14")

        expect(pos_t4).to be < pos_t3
        expect(pos_t3).to be < pos_t2
        expect(pos_t2).to be < pos_t1
      end

      it "leaves reason columns blank for snapshots marked to be deleted" do
        output = capture_stdout do
          ZfsMgmt.snapshot_policy(show_destroy: true)
        end

        # Kept rows have daily date in daily column
        expect(output).to match(/snap-2026-11-17\s+\|\s+\S+\s+\|\s+\|\s+2026-11-17\s+\|\s+\|\s+\|\s+\|/)
        expect(output).to match(/snap-2026-11-16\s+\|\s+\S+\s+\|\s+\|\s+2026-11-16\s+\|\s+\|\s+\|\s+\|/)
        # Deleted rows have blank policy columns
        expect(output).to match(/snap-2026-11-15\s+\|\s+\S+\s+\|\s+\|\s+\|\s+\|\s+\|\s+\|/)
        expect(output).to match(/snap-2026-11-14\s+\|\s+\S+\s+\|\s+\|\s+\|\s+\|\s+\|\s+\|/)
      end
    end
  end

  describe ZfsMgmt::ZfsMgr::Snapshot do
    describe "#policy" do
      it "defaults show_destroy to false" do
        expect(ZfsMgmt).to receive(:snapshot_policy).with(filter: ".+", show_destroy: false)
        described_class.start(["policy"])
      end

      it "passes show_destroy: true when --show-destroy flag is given" do
        expect(ZfsMgmt).to receive(:snapshot_policy).with(filter: ".+", show_destroy: true)
        described_class.start(["policy", "--show-destroy"])
      end
    end
  end

  describe ".send_state_db_path" do
    before do
      ZfsMgmt.global_options = {}
    end

    it "uses /var/lib/zfs_mgmt/send_state.pstore when running as root" do
      allow(Process).to receive(:euid).and_return(0)
      expect(ZfsMgmt.send_state_db_path).to eq("/var/lib/zfs_mgmt/send_state.pstore")
    end

    it "uses XDG_STATE_HOME/zfs_mgmt/send_state.pstore when set for non-root user" do
      allow(Process).to receive(:euid).and_return(1000)
      allow(ENV).to receive(:[]).and_call_original
      allow(ENV).to receive(:[]).with("XDG_STATE_HOME").and_return("/custom/xdg/state")
      expect(ZfsMgmt.send_state_db_path).to eq("/custom/xdg/state/zfs_mgmt/send_state.pstore")
    end

    it "defaults to ~/.local/state/zfs_mgmt/send_state.pstore for non-root user when XDG_STATE_HOME is unset" do
      allow(Process).to receive(:euid).and_return(1000)
      allow(ENV).to receive(:[]).and_call_original
      allow(ENV).to receive(:[]).with("XDG_STATE_HOME").and_return(nil)
      allow(Dir).to receive(:home).and_return("/home/testuser")
      expect(ZfsMgmt.send_state_db_path).to eq("/home/testuser/.local/state/zfs_mgmt/send_state.pstore")
    end
  end

  describe "send state tracking and management" do
    around do |example|
      Dir.mktmpdir do |tmpdir|
        @db_path = File.join(tmpdir, "state", "send_state.pstore")
        ZfsMgmt.global_options = {
          state_db: @db_path,
          zfs_binary: "zfs",
          mbuffer_binary: "mbuffer"
        }
        example.run
      end
    end

    it "records send state keyed by source and destination in PStore and overwrites matching entry" do
      ts1 = 1_700_000_000
      ts2 = 1_700_003_600
      status_fail = instance_double(Process::Status, exitstatus: 1)
      status_ok = instance_double(Process::Status, exitstatus: 0)

      ZfsMgmt.record_send_state("zpool/zfs/zfssub", status_fail, destination: "backup/pool/zfssub", timestamp: ts1)

      key = "zpool/zfs/zfssub -> backup/pool/zfssub"
      store = PStore.new(@db_path)
      raw = store.transaction(true) { store[key] }
      expect(raw).to be_a(String)
      expect(JSON.parse(raw)).to eq({
        "source" => "zpool/zfs/zfssub",
        "destination" => "backup/pool/zfssub",
        "timestamp" => ts1,
        "exit" => 1
      })

      ZfsMgmt.record_send_state("zpool/zfs/zfssub", status_ok, destination: "backup/pool/zfssub", timestamp: ts2)
      ZfsMgmt.record_send_state("zpool/zfs/zfssub", status_fail, destination: "host2:offsite/zfssub", timestamp: ts2)
      entries = ZfsMgmt.send_state_entries
      expect(entries[key]).to eq({
        "source" => "zpool/zfs/zfssub",
        "destination" => "backup/pool/zfssub",
        "timestamp" => ts2,
        "exit" => 0
      })
      expect(entries["zpool/zfs/zfssub -> host2:offsite/zfssub"]).to eq({
        "source" => "zpool/zfs/zfssub",
        "destination" => "host2:offsite/zfssub",
        "timestamp" => ts2,
        "exit" => 1
      })
    end

    it "deletes a specific (source, destination) entry or all entries for a source with send_state_delete" do
      ZfsMgmt.record_send_state("tank/a", 0, destination: "dest1/a", timestamp: 1_700_000_000)
      ZfsMgmt.record_send_state("tank/a", 0, destination: "dest2/a", timestamp: 1_700_000_050)
      ZfsMgmt.record_send_state("tank/b", 1, destination: "dest1/b", timestamp: 1_700_000_100)

      ZfsMgmt.send_state_delete("tank/a", "dest1/a")
      expect(ZfsMgmt.send_state_entries.keys).to eq(["tank/a -> dest2/a", "tank/b -> dest1/b"])

      ZfsMgmt.send_state_delete("tank/a")
      expect(ZfsMgmt.send_state_entries.keys).to eq(["tank/b -> dest1/b"])
    end

    it "filters entries by source or destination and reads legacy entries without source/destination fields" do
      store = ZfsMgmt.send_state_store(@db_path)
      store.transaction do
        store["legacy/ds"] = JSON.generate({"timestamp" => 1_700_000_000, "exit" => 0})
      end
      ZfsMgmt.record_send_state("tank/a", 0, destination: "backup/a", timestamp: 1_700_000_100)
      ZfsMgmt.record_send_state("tank/a", 1, destination: "offsite/a", timestamp: 1_700_000_200)

      all = ZfsMgmt.send_state_entries
      expect(all["legacy/ds"]).to eq({"source" => "legacy/ds", "timestamp" => 1_700_000_000, "exit" => 0})
      expect(ZfsMgmt.send_state_entries(filter: "offsite").keys).to eq(["tank/a -> offsite/a"])
    end

    it "wipes all entries with send_state_wipe" do
      ZfsMgmt.record_send_state("tank/a", 0, destination: "dest1/a", timestamp: 1_700_000_000)
      ZfsMgmt.record_send_state("tank/b", 1, destination: "dest1/b", timestamp: 1_700_000_100)

      ZfsMgmt.send_state_wipe
      expect(ZfsMgmt.send_state_entries).to be_empty
    end

    describe ".send_state_show" do
      let(:now) { Time.new(2026, 11, 18, 12, 0, 0).to_i }

      before do
        allow(Time).to receive(:now).and_return(Time.at(now))
      end

      it "prints a table of source, destination, timestamp, and exit when check is false" do
        ts = now - 3600
        ZfsMgmt.record_send_state("zpool/zfs/zfssub", 0, destination: "backup/pool/zfssub", timestamp: ts)

        output = capture_stdout do
          ZfsMgmt.send_state_show(check: false)
        end

        expect(output).to include("operation")
        expect(output).to include("source")
        expect(output).to include("destination")
        expect(output).to include("timestamp")
        expect(output).to include("exit")
        expect(output).to include("send")
        expect(output).to include("zpool/zfs/zfssub")
        expect(output).to include("backup/pool/zfssub")
        expect(output).to include(ZfsMgmt.local_epoch_to_datetime(ts).to_s)
      end

      it "labels recv state entries with operation 'recv' in table and 'zfs_recv' in --check output" do
        ts = now - 1800
        ZfsMgmt.record_send_state("tank/a", 0, destination: "backup/a", timestamp: ts)
        ZfsMgmt.record_send_state("prodhost:tank/b", 0, destination: "backup/b", timestamp: ts, operation: "recv")

        table_out = capture_stdout { ZfsMgmt.send_state_show(check: false) }
        expect(table_out).to include("recv")
        expect(table_out).to include("prodhost:tank/b")
        expect(table_out).to include("backup/b")

        check_out = capture_stdout { ZfsMgmt.send_state_show(check: true) }
        lines = check_out.strip.split("\n")
        expect(lines).to include("0 \"zfs_send tank/a -> backup/a\" age=1800;129600;259200 last send #{ZfsMgmt.local_epoch_to_datetime(ts)} exit 0")
        expect(lines).to include("0 \"zfs_recv prodhost:tank/b -> backup/b\" age=1800;129600;259200 last recv #{ZfsMgmt.local_epoch_to_datetime(ts)} exit 0")
      end

      it "prints Checkmk local check output with source and destination and OK/WARN/CRIT states" do
        ts_ok = now - (10 * 3600)         # 10h ago -> OK (0)
        ts_warn = now - (37 * 3600)       # 37h ago (> 36h) -> WARN (1)
        ts_crit_age = now - (73 * 3600)   # 73h ago (> 72h) -> CRIT (2)
        ts_crit_exit = now - (1 * 3600)   # 1h ago, exit 1 -> CRIT (2)

        ZfsMgmt.record_send_state("tank/ok", 0, destination: "backup/ok", timestamp: ts_ok)
        ZfsMgmt.record_send_state("tank/warn", 0, destination: "drhost:backup/warn", timestamp: ts_warn)
        ZfsMgmt.record_send_state("tank/crit_age", 0, destination: "backup/crit_age", timestamp: ts_crit_age)
        ZfsMgmt.record_send_state("tank/crit_exit", 1, destination: "backup/crit_exit", timestamp: ts_crit_exit)

        output = capture_stdout do
          ZfsMgmt.send_state_show(check: true)
        end

        lines = output.strip.split("\n")
        expect(lines.length).to eq(4)
        expect(lines).to include("0 \"zfs_send tank/ok -> backup/ok\" age=36000;129600;259200 last send #{ZfsMgmt.local_epoch_to_datetime(ts_ok)} exit 0")
        expect(lines).to include("1 \"zfs_send tank/warn -> drhost:backup/warn\" age=133200;129600;259200 last send #{ZfsMgmt.local_epoch_to_datetime(ts_warn)} exit 0")
        expect(lines).to include("2 \"zfs_send tank/crit_age -> backup/crit_age\" age=262800;129600;259200 last send #{ZfsMgmt.local_epoch_to_datetime(ts_crit_age)} exit 0")
        expect(lines).to include("2 \"zfs_send tank/crit_exit -> backup/crit_exit\" age=3600;129600;259200 last send #{ZfsMgmt.local_epoch_to_datetime(ts_crit_exit)} exit 1")
      end
    end

    describe ".zfs_send integration" do
      let(:zfs) { "tank/fs" }
      let(:props) do
        {
          "zfsmgmt:destination" => "backup/pool",
          "zfsmgmt:destination@source" => "local"
        }
      end
      let(:snaps) do
        {
          "tank/fs@snap1" => {"creation" => 1000},
          "tank/fs@snap2" => {"creation" => 2000}
        }
      end

      it "records completion time and exit code keyed by source and destination when an incremental zfs send executes" do
        allow(ZfsMgmt).to receive(:zfsget).with(zfs: "backup/pool/fs", command_prefix: []).and_return({
          "backup/pool/fs" => {}
        })
        allow(ZfsMgmt).to receive(:zfsget).with(
          zfs: "backup/pool/fs",
          types: ["snapshot"],
          command_prefix: [],
          properties: ["creation", "userrefs"]
        ).and_return({
          "backup/pool/fs@snap1" => {"creation" => 1000, "userrefs" => 0}
        })

        status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
        expect(ZfsMgmt).to receive(:system_com).and_return(status_ok)

        ZfsMgmt.zfs_send({mbuffer: true}, zfs, props, snaps)

        entries = ZfsMgmt.send_state_entries
        expect(entries).to have_key("tank/fs -> backup/pool/fs")
        expect(entries["tank/fs -> backup/pool/fs"]["source"]).to eq("tank/fs")
        expect(entries["tank/fs -> backup/pool/fs"]["destination"]).to eq("backup/pool/fs")
        expect(entries["tank/fs -> backup/pool/fs"]["exit"]).to eq(0)
        expect(entries["tank/fs -> backup/pool/fs"]["timestamp"]).to be_a(Integer)
      end

      it "does not record state when most recent snapshot already exists on remote" do
        allow(ZfsMgmt).to receive(:zfsget).with(zfs: "backup/pool/fs", command_prefix: []).and_return({
          "backup/pool/fs" => {}
        })
        allow(ZfsMgmt).to receive(:zfsget).with(
          zfs: "backup/pool/fs",
          types: ["snapshot"],
          command_prefix: [],
          properties: ["creation", "userrefs"]
        ).and_return({
          "backup/pool/fs@snap2" => {"creation" => 2000, "userrefs" => 0}
        })

        expect(ZfsMgmt).not_to receive(:system_com)
        ZfsMgmt.zfs_send({mbuffer: true}, zfs, props, snaps)
        expect(ZfsMgmt.send_state_entries).to be_empty
      end

      it "does not record state when noop is enabled" do
        allow(ZfsMgmt).to receive(:zfsget).with(zfs: "backup/pool/fs", command_prefix: []).and_return({
          "backup/pool/fs" => {}
        })
        allow(ZfsMgmt).to receive(:zfsget).with(
          zfs: "backup/pool/fs",
          types: ["snapshot"],
          command_prefix: [],
          properties: ["creation", "userrefs"]
        ).and_return({
          "backup/pool/fs@snap1" => {"creation" => 1000, "userrefs" => 0}
        })

        status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
        expect(ZfsMgmt).to receive(:system_com).and_return(status_ok)

        ZfsMgmt.zfs_send({mbuffer: true, noop: true}, zfs, props, snaps)
        expect(ZfsMgmt.send_state_entries).to be_empty
      end
    end
  end

  describe ZfsMgmt::ZfsMgr::Send do
    it "no longer defines a state subcommand" do
      expect(described_class.commands.keys).not_to include("state")
      expect(described_class.subcommands).not_to include("state")
      expect(defined?(ZfsMgmt::ZfsMgr::Send::State)).to be_nil
    end

    describe "#all recv_state CLI flags" do
      before do
        allow(ZfsMgmt).to receive(:lock).and_return(nil)
        allow(ZfsMgmt).to receive(:unlock)
      end

      it "passes recv_state: false when --no-recv-state is given" do
        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:recv_state]).to eq(false)
        end
        described_class.start(["all", "--no-recv-state"])
      end

      it "passes recv_state: true when --recv-state is given" do
        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:recv_state]).to eq(true)
        end
        described_class.start(["all", "--recv-state"])
      end

      it "passes recv_state: true when -s is given" do
        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:recv_state]).to eq(true)
        end
        described_class.start(["all", "-s"])
      end

      it "does not expose a --destination CLI option on send all" do
        expect(described_class.commands["all"].options.keys).not_to include("destination", :destination)
      end

      it "leaves mbuffer unset by default and passes --mbuffer / --no-mbuffer and --mbuffer-size when provided" do
        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts.key?(:mbuffer)).to eq(false)
          expect(opts[:mbuffer_size]).to be_nil
        end
        described_class.start(["all"])

        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:mbuffer]).to eq(false)
        end
        described_class.start(["all", "--no-mbuffer"])

        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:mbuffer]).to eq(true)
          expect(opts[:mbuffer_size]).to eq("512M")
        end
        described_class.start(["all", "--mbuffer", "--mbuffer-size", "512M"])
      end

      it "passes --verbose mbuffer, mbuffer_send, and mbuffer_recv through to zfs_send_all" do
        %w[mbuffer mbuffer_send mbuffer_recv].each do |mode|
          expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
            expect(opts[:verbose]).to eq(mode)
          end
          described_class.start(["all", "--verbose", mode])
        end
      end

      it "leaves hold unset by default and passes --hold, --no-hold, --hold-tag, and --holds without conflict" do
        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts.key?(:hold)).to eq(false)
          expect(opts[:hold_tag]).to be_nil
        end
        described_class.start(["all"])

        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:hold]).to eq(false)
        end
        described_class.start(["all", "--no-hold"])

        expect(ZfsMgmt).to receive(:zfs_send_all) do |opts|
          expect(opts[:hold]).to eq(true)
          expect(opts[:hold_tag]).to eq("rep_hold")
          expect(opts[:holds]).to eq(true)
        end
        described_class.start(["all", "--hold", "--hold-tag", "rep_hold", "-h"])
      end
    end
  end

  describe ".zfs_recv_com" do
    before do
      ZfsMgmt.global_options = {
        zfs_binary: "zfs",
        mbuffer_binary: "mbuffer"
      }
    end

    it "includes -s by default when neither CLI option nor zfsmgmt:recv_state property is set" do
      com = ZfsMgmt.zfs_recv_com({}, [], {}, "backup/pool/fs")
      expect(com).to eq(["zfs", "recv", "-s", '"backup/pool/fs"'])
    end

    it "includes -s when zfsmgmt:recv_state is true or on" do
      expect(ZfsMgmt.zfs_recv_com({}, [], {"zfsmgmt:recv_state" => "true"}, "backup/pool/fs")).to include("-s")
      expect(ZfsMgmt.zfs_recv_com({}, [], {"zfsmgmt:recv_state" => "on"}, "backup/pool/fs")).to include("-s")
    end

    it "omits -s when zfsmgmt:recv_state is false or off" do
      com_false = ZfsMgmt.zfs_recv_com({}, [], {"zfsmgmt:recv_state" => "false"}, "backup/pool/fs")
      expect(com_false).to eq(["zfs", "recv", '"backup/pool/fs"'])

      com_off = ZfsMgmt.zfs_recv_com({}, [], {"zfsmgmt:recv_state" => "off"}, "backup/pool/fs")
      expect(com_off).to eq(["zfs", "recv", '"backup/pool/fs"'])
    end

    it "omits -s when CLI option recv_state is false, overriding property" do
      com = ZfsMgmt.zfs_recv_com(
        Thor::CoreExt::HashWithIndifferentAccess.new(recv_state: false),
        [],
        {"zfsmgmt:recv_state" => "true"},
        "backup/pool/fs"
      )
      expect(com).to eq(["zfs", "recv", '"backup/pool/fs"'])
    end

    it "includes -s when CLI option recv_state is true, overriding zfsmgmt:recv_state=false" do
      com = ZfsMgmt.zfs_recv_com(
        Thor::CoreExt::HashWithIndifferentAccess.new(recv_state: true),
        [],
        {"zfsmgmt:recv_state" => "false"},
        "backup/pool/fs"
      )
      expect(com).to eq(["zfs", "recv", "-s", '"backup/pool/fs"'])
    end

    it "supports all recv flags, excludes, options, extra_opts, and remote ssh wrapping with mbuffer" do
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        noop: true,
        drop_holds: true,
        unmount: true,
        discard_first: true,
        force: true,
        verbose: "recv",
        exclude: ["mountpoint", "sharenfs"],
        option: ["readonly=on"],
        remote: "backup@remotehost",
        mbuffer: true,
        mbuffer_size: "512M"
      )
      com = ZfsMgmt.zfs_recv_com(opts, ["-o", "canmount=noauto"], {}, "backup/pool/fs")
      expect(com).to eq([
        "ssh",
        "-o", "BatchMode=yes",
        "backup@remotehost",
        "'mbuffer -q -m 512M | zfs recv -s -n -h -u -d -F -v -x mountpoint -x sharenfs -o readonly=on -o canmount=noauto \"backup/pool/fs\"'"
      ])
    end

    it "reads recv flags and remote host from zfsmgmt properties when CLI options are not set" do
      props = {
        "zfsmgmt:recv_force" => "true",
        "zfsmgmt:recv_unmount" => "on",
        "zfsmgmt:remote" => "root@drhost"
      }
      com = ZfsMgmt.zfs_recv_com({}, [], props, "backup/pool/fs")
      expect(com).to eq([
        "ssh",
        "-o", "BatchMode=yes",
        "root@drhost",
        "'mbuffer -q | zfs recv -s -u -F \"backup/pool/fs\"'"
      ])
    end

    it "extracts ssh remote from target or destination and strips host prefix from recv target" do
      com = ZfsMgmt.zfs_recv_com({}, [], {}, "zfs_recv@backuphost:backup/pool/fs")
      expect(com).to eq([
        "ssh",
        "-o", "BatchMode=yes",
        "zfs_recv@backuphost",
        "'mbuffer -q | zfs recv -s \"backup/pool/fs\"'"
      ])

      host_only = ZfsMgmt.zfs_recv_com({}, [], {}, "backuphost:backup/pool/fs")
      expect(host_only).to eq([
        "ssh",
        "-o", "BatchMode=yes",
        "backuphost",
        "'mbuffer -q | zfs recv -s \"backup/pool/fs\"'"
      ])
    end

    it "passes merged ssh_config options on remote zfs_recv_com and allows overriding BatchMode" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "ssh_config" => {"Compression" => "on", "ConnectTimeout" => "10"},
        "zfs" => {
          "tank/data" => {
            "ssh_config" => {"BatchMode" => "no", "Compression" => "yes"}
          }
        }
      )

      zfs_obj = ZfsMgmt.build_zfs_from_props("tank/data", {
        "zfsmgmt:ssh_config" => "ServerAliveInterval=30,Compression=no"
      })
      com = ZfsMgmt.zfs_recv_com({}, [], zfs_obj, "drhost:backup/tank/data")
      expect(com).to eq([
        "ssh",
        "-o", "ServerAliveInterval=30",
        "-o", "ConnectTimeout=10",
        "-o", "BatchMode=no",
        "-o", "Compression=yes",
        "drhost",
        "'mbuffer -q | zfs recv -s \"backup/tank/data\"'"
      ])
    end

    it "respects mbuffer and mbuffer_size precedence across CLI, per-zfs config, top-level config, and ZFS props" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "mbuffer" => false,
        "mbuffer_size" => "256M",
        "zfs" => {
          "tank/enabled" => {"mbuffer" => true, "mbuffer_size" => "1G"},
          "tank/toponly" => {}
        }
      )

      # Top-level mbuffer = false disables mbuffer when per-dataset doesn't override
      top_off = ZfsMgmt.build_zfs_from_props("tank/toponly", {"zfsmgmt:mbuffer" => "true"})
      expect(ZfsMgmt.zfs_recv_com({}, [], top_off, "drhost:backup/tank/toponly")).to eq([
        "ssh", "-o", "BatchMode=yes", "drhost", "'zfs recv -s \"backup/tank/toponly\"'"
      ])

      # Per-dataset mbuffer = true & mbuffer_size = 1G override top-level config
      ds_on = ZfsMgmt.build_zfs_from_props("tank/enabled", {"zfsmgmt:mbuffer" => "false", "zfsmgmt:mbuffer_size" => "64M"})
      expect(ZfsMgmt.zfs_recv_com({}, [], ds_on, "drhost:backup/tank/enabled")).to eq([
        "ssh", "-o", "BatchMode=yes", "drhost", "'mbuffer -q -m 1G | zfs recv -s \"backup/tank/enabled\"'"
      ])

      # CLI --no-mbuffer and --mbuffer-size override per-dataset config
      cli_off = Thor::CoreExt::HashWithIndifferentAccess.new(mbuffer: false)
      expect(ZfsMgmt.zfs_recv_com(cli_off, [], ds_on, "drhost:backup/tank/enabled")).to eq([
        "ssh", "-o", "BatchMode=yes", "drhost", "'zfs recv -s \"backup/tank/enabled\"'"
      ])

      cli_size = Thor::CoreExt::HashWithIndifferentAccess.new(mbuffer: true, mbuffer_size: "2G")
      expect(ZfsMgmt.zfs_recv_com(cli_size, [], top_off, "drhost:backup/tank/toponly")).to eq([
        "ssh", "-o", "BatchMode=yes", "drhost", "'mbuffer -q -m 2G | zfs recv -s \"backup/tank/toponly\"'"
      ])
    end

    it "omits volume-unsupported properties from -x and -o when receiving a volume" do
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        exclude: %w[mountpoint canmount quota sharenfs],
        option: %w[mountpoint=none canmount=off quota=10G readonly=on]
      )
      vol_props = {"type" => "volume"}
      com = ZfsMgmt.zfs_recv_com(opts, [], vol_props, "backup/pool/zvol")
      expect(com).to eq([
        "zfs", "recv", "-s", "-x", "sharenfs", "-o", "readonly=on", '"backup/pool/zvol"'
      ])

      vol_obj = ZfsMgmt::Zfs.new(name: "tank/zvol", type: "volume")
      com_obj = ZfsMgmt.zfs_recv_com(opts, [], vol_obj, "backup/pool/zvol")
      expect(com_obj).to eq([
        "zfs", "recv", "-s", "-x", "sharenfs", "-o", "readonly=on", '"backup/pool/zvol"'
      ])
    end

    it "passes mountpoint, canmount, and quota in -x and -o when receiving a filesystem" do
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        exclude: %w[mountpoint canmount quota],
        option: %w[mountpoint=none canmount=off quota=10G]
      )
      fs_props = {"type" => "filesystem"}
      com = ZfsMgmt.zfs_recv_com(opts, [], fs_props, "backup/pool/fs")
      expect(com).to eq([
        "zfs", "recv", "-s",
        "-x", "mountpoint", "-x", "canmount", "-x", "quota",
        "-o", "mountpoint=none", "-o", "canmount=off", "-o", "quota=10G",
        '"backup/pool/fs"'
      ])
    end

    it "merges config.excludes and config.overrides with CLI options and supports ** knockouts" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "excludes" => %w[mountpoint sharenfs],
        "overrides" => {"canmount" => "off", "readonly" => "on"}
      )

      fs_com = ZfsMgmt.zfs_recv_com({}, [], {"type" => "filesystem"}, "backup/pool/fs")
      expect(fs_com).to eq([
        "zfs", "recv", "-s",
        "-x", "mountpoint", "-x", "sharenfs",
        "-o", "canmount=off", "-o", "readonly=on",
        '"backup/pool/fs"'
      ])

      vol_com = ZfsMgmt.zfs_recv_com({}, [], {"type" => "volume"}, "backup/pool/zvol")
      expect(vol_com).to eq([
        "zfs", "recv", "-s",
        "-x", "sharenfs",
        "-o", "readonly=on",
        '"backup/pool/zvol"'
      ])

      cli_opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        exclude: ["**sharenfs", "quota"],
        option: ["canmount=**", "compression=lz4"]
      )
      cli_com = ZfsMgmt.zfs_recv_com(cli_opts, [], {"type" => "filesystem"}, "backup/pool/fs")
      expect(cli_com).to eq([
        "zfs", "recv", "-s",
        "-x", "mountpoint", "-x", "quota",
        "-o", "readonly=on", "-o", "compression=lz4",
        '"backup/pool/fs"'
      ])

      clear_opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        exclude: ["**", "quota"],
        option: ["**", "compression=zstd"]
      )
      clear_com = ZfsMgmt.zfs_recv_com(clear_opts, [], {"type" => "filesystem"}, "backup/pool/fs")
      expect(clear_com).to eq([
        "zfs", "recv", "-s",
        "-x", "quota",
        "-o", "compression=zstd",
        '"backup/pool/fs"'
      ])
    end

    it "merges zfsmgmt:excludes and zfsmgmt:overrides across all precedence layers with ** knockouts" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "excludes" => %w[mountpoint sharenfs],
        "overrides" => {"canmount" => "noauto", "readonly" => "on"},
        "zfs" => {
          "tank" => {
            "excludes" => %w[sharesmb],
            "overrides" => {"atime" => "off", "readonly" => "**"}
          },
          "tank/data" => {
            "excludes" => %w[**sharenfs quota],
            "overrides" => {"compression" => "zstd", "canmount" => "**"}
          }
        }
      )

      zfs_props = {
        "type" => "filesystem",
        "zfsmgmt:excludes" => "aclinherit,mountpoint",
        "zfsmgmt:overrides" => "exec=off,atime=on,readonly=off"
      }
      zfs_obj = ZfsMgmt.build_zfs_from_props("tank/data/sub", zfs_props)
      cli_opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        exclude: ["**aclinherit", "recordsize"],
        option: ["readonly=on", "exec=**"]
      )

      com = ZfsMgmt.zfs_recv_com(cli_opts, [], zfs_obj, "backup/tank/data/sub")
      expect(com).to eq([
        "zfs", "recv", "-s",
        "-x", "mountpoint", "-x", "sharesmb", "-x", "quota", "-x", "recordsize",
        "-o", "atime=off", "-o", "compression=zstd", "-o", "readonly=on",
        '"backup/tank/data/sub"'
      ])
    end

    it "filters volume-unsupported properties after merging across ZFS props, config, and CLI" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "excludes" => %w[mountpoint],
        "overrides" => {"canmount" => "noauto"},
        "zfs" => {
          "tank/zvol" => {
            "excludes" => %w[quota sharenfs],
            "overrides" => {"readonly" => "on"}
          }
        }
      )

      zfs_obj = ZfsMgmt.build_zfs_from_props("tank/zvol", {
        "type" => "volume",
        "zfsmgmt:excludes" => "sharesmb",
        "zfsmgmt:overrides" => "quota=10G,compression=lz4"
      })
      cli_opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        exclude: ["canmount"],
        option: ["mountpoint=none", "atime=off"]
      )

      com = ZfsMgmt.zfs_recv_com(cli_opts, [], zfs_obj, "backup/tank/zvol")
      expect(com).to eq([
        "zfs", "recv", "-s",
        "-x", "sharesmb", "-x", "sharenfs",
        "-o", "compression=lz4", "-o", "readonly=on", "-o", "atime=off",
        '"backup/tank/zvol"'
      ])
    end
  end

  describe ".merge_excludes and .merge_overrides" do
    it "merges excludes in order, deduplicates, and applies ** knockouts and re-additions" do
      merged = ZfsMgmt.merge_excludes(
        "mountpoint, sharenfs",
        %w[sharenfs quota **mountpoint],
        %w[mountpoint atime]
      )
      expect(merged).to eq(%w[sharenfs quota mountpoint atime])

      cleared = ZfsMgmt.merge_excludes(%w[mountpoint sharenfs], %w[** quota])
      expect(cleared).to eq(%w[quota])
    end

    it "merges overrides in order, preserves = in values, and handles ** knockouts" do
      merged = ZfsMgmt.merge_overrides(
        "sharenfs=rw=10.0.0.0/8,canmount=noauto,readonly=on",
        {"canmount" => "**", "atime" => "off"},
        ["readonly=**", "canmount=off"]
      )
      expect(merged).to eq({
        "sharenfs" => "rw=10.0.0.0/8",
        "atime" => "off",
        "canmount" => "off"
      })

      cleared = ZfsMgmt.merge_overrides({"a" => "1", "b" => "2"}, ["**", "c=3"])
      expect(cleared).to eq({"c" => "3"})

      preserved = ZfsMgmt.merge_overrides({"a" => "1"}, {"a" => "**", "b" => "2"}, strip_knockouts: false)
      expect(preserved).to eq({"a" => "**", "b" => "2"})
    end
  end

  describe ".parse_ssh_config, .merge_ssh_config, .resolve_ssh_config, and .ssh_command_prefix" do
    it "merges ssh_config case-insensitively with BatchMode=yes default and supports ** knockouts" do
      merged = ZfsMgmt.merge_ssh_config(
        ZfsMgmt::DEFAULT_SSH_CONFIG,
        "Compression=on,batchmode=no",
        {"Compression" => "yes", "ConnectTimeout" => "15"}
      )
      expect(merged).to eq({
        "batchmode" => "no",
        "Compression" => "yes",
        "ConnectTimeout" => "15"
      })

      knocked_out = ZfsMgmt.merge_ssh_config(
        ZfsMgmt::DEFAULT_SSH_CONFIG,
        {"BatchMode" => "**", "Compression" => "yes"}
      )
      expect(knocked_out).to eq({"Compression" => "yes"})

      cleared = ZfsMgmt.merge_ssh_config(
        ZfsMgmt::DEFAULT_SSH_CONFIG,
        ["**", "UserKnownHostsFile=/dev/null"]
      )
      expect(cleared).to eq({"UserKnownHostsFile" => "/dev/null"})
    end

    it "resolves ssh_config across DEFAULT_SSH_CONFIG, ZFS prop, top-level config, and per-dataset config" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "ssh_config" => {"Compression" => "on", "ServerAliveInterval" => "60"},
        "zfs" => {
          "tank" => {"ssh_config" => {"ConnectTimeout" => "20"}},
          "tank/data" => {"ssh_config" => {"BatchMode" => "no", "Compression" => "yes"}}
        }
      )

      zfs_obj = ZfsMgmt.build_zfs_from_props("tank/data/sub", {
        "zfsmgmt:ssh_config" => "BatchMode=yes,ConnectTimeout=5,Ciphers=aes256-gcm@openssh.com"
      })

      expect(ZfsMgmt.resolve_ssh_config(zfs_obj)).to eq({
        "BatchMode" => "no",
        "ConnectTimeout" => "20",
        "Ciphers" => "aes256-gcm@openssh.com",
        "Compression" => "yes",
        "ServerAliveInterval" => "60"
      })
    end

    it "builds ssh_command_prefix with -o option=value and quotes options containing spaces" do
      expect(ZfsMgmt.ssh_command_prefix(nil)).to eq([])
      expect(ZfsMgmt.ssh_command_prefix("")).to eq([])
      expect(ZfsMgmt.ssh_command_prefix("drhost")).to eq(["ssh", "-o", "BatchMode=yes", "drhost"])
      expect(ZfsMgmt.ssh_command_prefix("user@drhost", {
        "BatchMode" => "no",
        "ProxyCommand" => "ssh -W %h:%p bastion"
      })).to eq([
        "ssh",
        "-o", "BatchMode=no",
        "-o", '"ProxyCommand=ssh -W %h:%p bastion"',
        "user@drhost"
      ])
    end
  end

  describe ".custom_properties" do
    it "returns all expected zfsmgmt:* property names" do
      props = ZfsMgmt.custom_properties
      expect(props).to include(
        "zfsmgmt:policy",
        "zfsmgmt:manage",
        "zfsmgmt:strategy",
        "zfsmgmt:minage",
        "zfsmgmt:matchsnaps",
        "zfsmgmt:ignoresnaps",
        "zfsmgmt:prefersnaps",
        "zfsmgmt:snapshot",
        "zfsmgmt:snap_prefix",
        "zfsmgmt:snap_timestamp",
        "zfsmgmt:send",
        "zfsmgmt:remote",
        "zfsmgmt:destination",
        "zfsmgmt:recv",
        "zfsmgmt:source",
        "zfsmgmt:recv_state",
        "zfsmgmt:mbuffer",
        "zfsmgmt:mbuffer_size",
        "zfsmgmt:hold",
        "zfsmgmt:hold_tag",
        "zfsmgmt:excludes",
        "zfsmgmt:overrides",
        "zfsmgmt:ssh_config"
      )
      expect(props.all? { |p| p.start_with?("zfsmgmt:") }).to be(true)
    end
  end

  describe ".timespec_to_seconds" do
    it "converts seconds, minutes, hours, days, weeks, and unitless numbers" do
      expect(ZfsMgmt.timespec_to_seconds("45")).to eq(45)
      expect(ZfsMgmt.timespec_to_seconds("30s")).to eq(30)
      expect(ZfsMgmt.timespec_to_seconds("5m")).to eq(300)
      expect(ZfsMgmt.timespec_to_seconds("2h")).to eq(7200)
      expect(ZfsMgmt.timespec_to_seconds("3d")).to eq(259_200)
      expect(ZfsMgmt.timespec_to_seconds("1w")).to eq(604_800)
      expect(ZfsMgmt.timespec_to_seconds("2D")).to eq(172_800)
    end

    it "raises an error for invalid timespec strings" do
      expect { ZfsMgmt.timespec_to_seconds("abc") }.to raise_error(StandardError)
    end
  end

  describe ".policy_parser" do
    it "parses combined timeframe policy strings case-insensitively" do
      res = ZfsMgmt.policy_parser("24h14d4w12m2y")
      expect(res).to eq({
        "hourly" => 24,
        "daily" => 14,
        "weekly" => 4,
        "monthly" => 12,
        "yearly" => 2
      })
    end

    it "defaults unspecified timeframes to 0" do
      res = ZfsMgmt.policy_parser("7D")
      expect(res).to eq({
        "hourly" => 0,
        "daily" => 7,
        "weekly" => 0,
        "monthly" => 0,
        "yearly" => 0
      })
    end

    it "raises ArgumentError when policy string contains no valid tokens" do
      expect { ZfsMgmt.policy_parser("invalid") }.to raise_error(ArgumentError, /unable to parse the policy configuration/)
    end
  end

  describe "utility helpers" do
    it "quotes strings with .sq and .dq" do
      expect(ZfsMgmt.sq("hello")).to eq("'hello'")
      expect(ZfsMgmt.dq("hello")).to eq('"hello"')
    end

    it "checks boolean property strings with .prop_on? and .prop_off?" do
      expect(ZfsMgmt.prop_on?("true")).to be(true)
      expect(ZfsMgmt.prop_on?("on")).to be(true)
      expect(ZfsMgmt.prop_on?("false")).to be(false)

      expect(ZfsMgmt.prop_off?("false")).to be(true)
      expect(ZfsMgmt.prop_off?("off")).to be(true)
      expect(ZfsMgmt.prop_off?("true")).to be(false)
    end

    it "matches filesystem names with .match_filter?" do
      expect(ZfsMgmt.match_filter?("tank/data/sub", "^tank/data")).to be_truthy
      expect(ZfsMgmt.match_filter?("rpool/ROOT", "^tank/data")).to be_nil
    end

    it "compares hash values against Array, Hash, Method, Regexp, and literal values with .key_comp?" do
      h = {
        "flag" => "on",
        "mode" => "recursive",
        "num" => 42
      }
      expect(ZfsMgmt.key_comp?(h, "missing")).to be(false)
      expect(ZfsMgmt.key_comp?(h, "flag")).to be(true)
      expect(ZfsMgmt.key_comp?(h, "mode", ["local", "recursive"])).to be(true)
      expect(ZfsMgmt.key_comp?(h, "mode", {"recursive" => 1})).to be(true)
      expect(ZfsMgmt.key_comp?(h, "mode", /^recur/)).to be_truthy
      expect(ZfsMgmt.key_comp?(h, "num", 42)).to be(true)
      expect(ZfsMgmt.key_comp?(h, "num", 99)).to be(false)
    end

    it "sets ZfsMgmt.logger severity with .set_log_level and falls back to ZFS_MGMT_LOGLEVEL" do
      old_level = ZfsMgmt.logger.level
      old_env = ENV["ZFS_MGMT_LOGLEVEL"]
      begin
        ZfsMgmt.set_log_level("debug")
        expect(ZfsMgmt.logger.level).to eq(Logger::DEBUG)
        ZfsMgmt.set_log_level("INFO")
        expect(ZfsMgmt.logger.level).to eq(Logger::INFO)
        ZfsMgmt.set_log_level("warn")
        expect(ZfsMgmt.logger.level).to eq(Logger::WARN)
        ZfsMgmt.set_log_level("error")
        expect(ZfsMgmt.logger.level).to eq(Logger::ERROR)
        ZfsMgmt.set_log_level("fatal")
        expect(ZfsMgmt.logger.level).to eq(Logger::FATAL)
        ZfsMgmt.set_log_level("unknown")
        expect(ZfsMgmt.logger.level).to eq(Logger::UNKNOWN)
        ZfsMgmt.set_log_level("3")
        expect(ZfsMgmt.logger.level).to eq(3)

        ENV["ZFS_MGMT_LOGLEVEL"] = "error"
        ZfsMgmt.set_log_level
        expect(ZfsMgmt.logger.level).to eq(Logger::ERROR)

        ENV["ZFS_MGMT_LOGLEVEL"] = "fatal"
        ZfsMgmt.set_log_level(nil)
        expect(ZfsMgmt.logger.level).to eq(Logger::FATAL)
      ensure
        ENV["ZFS_MGMT_LOGLEVEL"] = old_env
        ZfsMgmt.logger.level = old_level
      end
    end
  end

  describe ".zfsget" do
    before do
      ZfsMgmt.global_options = {zfs_binary: "zfs"}
    end

    it "parses tab-delimited zfs get output and translates integer properties and sources" do
      stdout = [
        "tank/data\tcreation\t1700000000\t-",
        "tank/data\tuserrefs\t2\t-",
        "tank/data\tzfsmgmt:manage\ttrue\tlocal",
        "tank/data\tzfsmgmt:policy\t14d\tinherited from tank"
      ].join("\n") + "\n"
      status = instance_double(Process::Status, signaled?: false, success?: true)

      expect(Open3).to receive(:capture3).with("zfs get -Hp creation,userrefs,zfsmgmt:manage -t filesystem tank/data")
        .and_return([stdout, "", status])

      res = ZfsMgmt.zfsget(
        properties: ["creation", "userrefs", "zfsmgmt:manage"],
        types: ["filesystem"],
        zfs: "tank/data"
      )

      expect(res).to eq({
        "tank/data" => {
          "creation" => 1_700_000_000,
          "userrefs" => 2,
          "zfsmgmt:manage" => "true",
          "zfsmgmt:manage@source" => "local",
          "zfsmgmt:policy" => "14d",
          "zfsmgmt:policy@source" => "inherited from tank"
        }
      })
    end

    it "raises ZfsDatasetNotFoundError without logging an error when dataset does not exist" do
      status = instance_double(Process::Status, signaled?: false, success?: false, exitstatus: 1)
      expect(Open3).to receive(:capture3).and_return(["", "cannot open 'tank/nonexistent': dataset does not exist\n", status])
      expect(ZfsMgmt.logger).not_to receive(:error)

      expect {
        ZfsMgmt.zfsget(zfs: "tank/nonexistent")
      }.to raise_error(ZfsMgmt::ZfsDatasetNotFoundError, /dataset does not exist: tank\/nonexistent/)
    end

    it "raises ZfsGetError and logs an error when command exits non-zero for other failures" do
      status = instance_double(Process::Status, signaled?: false, success?: false, exitstatus: 255)
      expect(Open3).to receive(:capture3).and_return(["out line\n", "ssh: connect to host backup port 22: Connection refused\n", status])
      expect(ZfsMgmt.logger).to receive(:error).with(/failed to execute.*exit status 255/)
      expect(ZfsMgmt.logger).to receive(:error).with("stderr: ssh: connect to host backup port 22: Connection refused")

      expect {
        ZfsMgmt.zfsget(zfs: "tank/data", command_prefix: ["ssh", "backup"])
      }.to raise_error(ZfsMgmt::ZfsGetError, /failed to execute.*exit status 255/)
    end

    it "raises ZfsGetError when process is signaled" do
      status = instance_double(Process::Status, signaled?: true, termsig: 15)
      expect(Open3).to receive(:capture3).and_return(["", "", status])

      expect {
        ZfsMgmt.zfsget(zfs: "tank/data")
      }.to raise_error(ZfsMgmt::ZfsGetError, /process was signalled.*termsig 15/)
    end
  end

  describe ".zfs_list_datasets" do
    before do
      ZfsMgmt.global_options = {zfs_binary: "zfs"}
    end

    it "parses tab-delimited name and type recursively with optional ssh command_prefix" do
      stdout = "tank/prod\tfilesystem\ntank/prod/data\tfilesystem\ntank/prod/zvol\tvolume\n"
      status = instance_double(Process::Status, signaled?: false, success?: true)

      expect(Open3).to receive(:capture3)
        .with("ssh -o BatchMode=yes srchost zfs list -H -o name,type -t filesystem,volume -r tank/prod")
        .and_return([stdout, "", status])

      res = ZfsMgmt.zfs_list_datasets(
        zfs: "tank/prod",
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"]
      )
      expect(res).to eq({
        "tank/prod" => "filesystem",
        "tank/prod/data" => "filesystem",
        "tank/prod/zvol" => "volume"
      })
    end

    it "raises ZfsDatasetNotFoundError and ZfsGetError appropriately" do
      missing = instance_double(Process::Status, signaled?: false, success?: false, exitstatus: 1)
      expect(Open3).to receive(:capture3).and_return(["", "cannot open 'tank/missing': dataset does not exist\n", missing])
      expect { ZfsMgmt.zfs_list_datasets(zfs: "tank/missing") }.to raise_error(ZfsMgmt::ZfsDatasetNotFoundError)

      failed = instance_double(Process::Status, signaled?: false, success?: false, exitstatus: 255)
      expect(Open3).to receive(:capture3).and_return(["", "ssh: connect failed\n", failed])
      expect(ZfsMgmt.logger).to receive(:error).with(/failed to execute.*exit status 255/)
      expect(ZfsMgmt.logger).to receive(:error).with("stderr: ssh: connect failed")
      expect { ZfsMgmt.zfs_list_datasets(zfs: "tank/prod") }.to raise_error(ZfsMgmt::ZfsGetError)
    end
  end

  describe ".zfs_managed_list" do
    it "filters filesystems by regex and property_match and returns Zfs instances without eagerly fetching snapshots" do
      allow(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return({
        "tank/managed" => {"zfsmgmt:manage" => "true", "zfsmgmt:policy" => "7d"},
        "tank/unmanaged" => {"zfsmgmt:manage" => "false"},
        "tank/also_managed" => {"zfsmgmt:manage" => "on"},
        "other/managed" => {"zfsmgmt:manage" => "true"}
      })

      expect(ZfsMgmt).not_to receive(:zfsget).with(hash_including(types: ["snapshot"]))

      res = ZfsMgmt.zfs_managed_list(filter: "^tank/")
      expect(res.length).to eq(2)
      expect(res).to all(be_a(ZfsMgmt::Zfs))
      expect(res.map(&:name)).to eq(["tank/managed", "tank/also_managed"])
      expect(res.first.manage).to eq(true)
      expect(res.first.policy).to eq("7d")
      expect(res.first.snapshots_loaded?).to eq(false)
    end

    it "supports filtering by snapshot: true and send_enabled: true with source resolution" do
      allow(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return({
        "tank/snap_local" => {"zfsmgmt:snapshot" => "recursive", "zfsmgmt:snapshot@source" => "local"},
        "tank/snap_inherited" => {"zfsmgmt:snapshot" => "recursive", "zfsmgmt:snapshot@source" => "inherited from tank/snap_local"},
        "tank/send_ok" => {"zfsmgmt:send" => "true", "zfsmgmt:send@source" => "local", "zfsmgmt:destination" => "b/p", "zfsmgmt:destination@source" => "local"},
        "tank/send_recv" => {"zfsmgmt:send" => "true", "zfsmgmt:send@source" => "received", "zfsmgmt:destination" => "b/p", "zfsmgmt:destination@source" => "received"}
      })

      snap_list = ZfsMgmt.zfs_managed_list(property_match: {snapshot: true})
      expect(snap_list.map(&:name)).to eq(["tank/snap_local"])
      expect(snap_list.first.snapshot_recursive).to eq(true)

      send_list = ZfsMgmt.zfs_managed_list(property_match: {send_enabled: true})
      expect(send_list.map(&:name)).to eq(["tank/send_ok"])
      expect(send_list.first.destination).to eq("b/p/send_ok")
    end

    it "includes config-only datasets when include_config_only: true is passed" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {
          "backup/existing" => {"recv" => true, "source" => "srchost:tank/existing"},
          "backup/newds" => {"recv" => true, "source" => "srchost:tank/newds"}
        }
      )

      allow(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return({
        "backup/existing" => {"type" => "filesystem"}
      })

      recv_list = ZfsMgmt.zfs_managed_list(property_match: {recv_enabled: true}, include_config_only: true)
      expect(recv_list.map(&:name)).to eq(["backup/existing", "backup/newds"])
      expect(recv_list.last.source).to eq("srchost:tank/newds")
      expect(recv_list.last.recv_enabled).to eq(true)
    end

    it "merges config properties over ZFS user properties and propagates config inheritance" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {
          "tank" => {
            "manage" => true,
            "policy" => "30d",
            "destination" => "configpool"
          },
          "tank/child" => {
            "send" => true,
            "remote" => "root@config-remote"
          }
        }
      )

      allow(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return({
        "tank/child" => {
          "zfsmgmt:manage" => "false",
          "zfsmgmt:policy" => "7d",
          "zfsmgmt:minage" => "2h",
          "zfsmgmt:remote" => "root@zfs-remote"
        }
      })

      res = ZfsMgmt.zfs_managed_list
      expect(res.length).to eq(1)
      child = res.first
      expect(child.name).to eq("tank/child")
      # Config overrides ZFS user properties and inherits from tank in config
      expect(child.manage).to eq(true)
      expect(child.policy).to eq("30d")
      expect(child.send_enabled).to eq(true)
      expect(child.remote).to eq("root@config-remote")
      expect(child.destination).to eq("root@config-remote:configpool/tank/child")
      # ZFS user properties not specified in config are preserved
      expect(child.minage).to eq("2h")
    end
  end

  describe ".config_dir" do
    before do
      ZfsMgmt.global_options = {}
    end

    it "uses /etc/zfsmgr when running as root" do
      allow(Process).to receive(:euid).and_return(0)
      expect(ZfsMgmt.config_dir).to eq("/etc/zfsmgr")
    end

    it "uses XDG_CONFIG_HOME/zfsmgr when set for non-root user" do
      allow(Process).to receive(:euid).and_return(1000)
      allow(ENV).to receive(:[]).and_call_original
      allow(ENV).to receive(:[]).with("XDG_CONFIG_HOME").and_return("/custom/xdg/config")
      expect(ZfsMgmt.config_dir).to eq("/custom/xdg/config/zfsmgr")
    end

    it "defaults to ~/.config/zfsmgr for non-root user when XDG_CONFIG_HOME is unset" do
      allow(Process).to receive(:euid).and_return(1000)
      allow(ENV).to receive(:[]).and_call_original
      allow(ENV).to receive(:[]).with("XDG_CONFIG_HOME").and_return(nil)
      allow(Dir).to receive(:home).and_return("/home/testuser")
      expect(ZfsMgmt.config_dir).to eq("/home/testuser/.config/zfsmgr")
    end

    it "uses global_options[:config_dir] when specified" do
      ZfsMgmt.global_options = {config_dir: "/tmp/custom_zfsmgr"}
      expect(ZfsMgmt.config_dir).to eq("/tmp/custom_zfsmgr")
    end
  end

  describe ".snapshot_destroy_policy" do
    let(:zfs) { "tank/data" }
    # Same day (2026-11-17) at 08:00, 12:00, 16:00, plus previous day (2026-11-16) at 10:00
    let(:t_day2_late) { Time.new(2026, 11, 17, 16, 0, 0).to_i }
    let(:t_day2_mid) { Time.new(2026, 11, 17, 12, 0, 0).to_i }
    let(:t_day2_early) { Time.new(2026, 11, 17, 8, 0, 0).to_i }
    let(:t_day1) { Time.new(2026, 11, 16, 10, 0, 0).to_i }

    let(:snaps) do
      {
        "tank/data@auto-3" => {"creation" => t_day2_late},
        "tank/data@pref-2" => {"creation" => t_day2_mid},
        "tank/data@auto-1" => {"creation" => t_day2_early},
        "tank/data@day1" => {"creation" => t_day1}
      }
    end

    it "selects oldest snapshot in period by default and never deletes the newest overall snapshot" do
      props = {"zfsmgmt:policy" => "1d"}
      saved, saved_snaps, deleteme = ZfsMgmt.snapshot_destroy_policy(zfs, props, snaps)

      expect(saved["daily"]["2026-11-17"]).to eq("tank/data@auto-1")
      expect(saved_snaps).to eq(["tank/data@auto-1"])
      # auto-3 is the very newest snapshot overall, so it is protected from deletion
      expect(deleteme).to contain_exactly("tank/data@pref-2", "tank/data@day1")
    end

    it "selects youngest snapshot in period when strategy is youngest" do
      props = {
        "zfsmgmt:policy" => "1d",
        "zfsmgmt:strategy" => "youngest"
      }
      saved, saved_snaps, deleteme = ZfsMgmt.snapshot_destroy_policy(zfs, props, snaps)

      expect(saved["daily"]["2026-11-17"]).to eq("tank/data@auto-3")
      expect(saved_snaps).to eq(["tank/data@auto-3"])
      expect(deleteme).to contain_exactly("tank/data@pref-2", "tank/data@auto-1", "tank/data@day1")
    end

    it "prefers snapshots matching zfsmgmt:prefersnaps even under youngest strategy" do
      props = {
        "zfsmgmt:policy" => "1d",
        "zfsmgmt:strategy" => "youngest",
        "zfsmgmt:prefersnaps" => "^pref-"
      }
      saved, _saved_snaps, _deleteme = ZfsMgmt.snapshot_destroy_policy(zfs, props, snaps)
      expect(saved["daily"]["2026-11-17"]).to eq("tank/data@pref-2")
    end

    it "skips snapshots matching zfsmgmt:ignoresnaps from both policy saving and deletion" do
      props = {
        "zfsmgmt:policy" => "1d",
        "zfsmgmt:ignoresnaps" => "^day1|^auto-1"
      }
      saved, _saved_snaps, deleteme = ZfsMgmt.snapshot_destroy_policy(zfs, props, snaps)
      expect(saved["daily"]["2026-11-17"]).to eq("tank/data@pref-2")
      expect(deleteme).to be_empty
    end

    it "only considers snapshots matching zfsmgmt:matchsnaps for policy saving" do
      props = {
        "zfsmgmt:policy" => "1d",
        "zfsmgmt:matchsnaps" => "^pref-"
      }
      saved, _saved_snaps, deleteme = ZfsMgmt.snapshot_destroy_policy(zfs, props, snaps)
      expect(saved["daily"]["2026-11-17"]).to eq("tank/data@pref-2")
      expect(deleteme).to contain_exactly("tank/data@auto-1", "tank/data@day1")
    end

    it "protects snapshots younger than zfsmgmt:minage from deletion" do
      allow(Time).to receive(:now).and_return(Time.at(t_day2_late + 600))
      props = {
        "zfsmgmt:policy" => "1d",
        "zfsmgmt:minage" => "6h"
      }
      _saved, _saved_snaps, deleteme = ZfsMgmt.snapshot_destroy_policy(zfs, props, snaps)
      # pref-2 is only 4h10m old (< 6h minage), so only day1 is deleted
      expect(deleteme).to eq(["tank/data@day1"])
    end
  end

  describe ".snapshot_destroy" do
    before do
      ZfsMgmt.global_options = {zfs_binary: "zfs"}
    end

    it "builds a batched zfs destroy command with oldest snapshots first and respects noop and verbose" do
      snaps = {
        "tank/data@s3" => {"creation" => Time.new(2026, 11, 17, 12, 0, 0).to_i},
        "tank/data@s2" => {"creation" => Time.new(2026, 11, 16, 12, 0, 0).to_i},
        "tank/data@s1" => {"creation" => Time.new(2026, 11, 15, 12, 0, 0).to_i}
      }
      zfs_obj = ZfsMgmt::Zfs.new(name: "tank/data", manage: true, policy: "1d", snapshots: snaps)
      allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([zfs_obj])

      expect(ZfsMgmt).to receive(:system_com).with(["zfs", "destroy", "-d", "-n", "-v", "tank/data@s1,s2"])
      ZfsMgmt.snapshot_destroy(noop: true, verbose: true, filter: "^tank/")
    end

    it "skips filesystems with missing or invalid zfsmgmt:policy without fetching snapshots for missing policy" do
      snaps = {"tank/badpolicy@s1" => {"creation" => 1000}}
      nopolicy = ZfsMgmt::Zfs.new(name: "tank/nopolicy", manage: true)
      badpolicy = ZfsMgmt::Zfs.new(name: "tank/badpolicy", manage: true, policy: "bogus", snapshots: snaps)
      allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([nopolicy, badpolicy])

      expect(ZfsMgmt).not_to receive(:zfsget)
      expect(ZfsMgmt).not_to receive(:system_com)
      ZfsMgmt.snapshot_destroy
      expect(nopolicy.snapshots_loaded?).to eq(false)
    end
  end

  describe ".snapshot_create" do
    before do
      ZfsMgmt.global_options = {"zfs_binary" => "zfs"}
    end

    it "creates snapshots for filesystems with zfsmgmt:snapshot enabled, including recursive and custom prefix/timestamp" do
      fixed_dt = DateTime.parse("2026-11-18T10:20:30+00:00")
      allow(DateTime).to receive(:now).and_return(fixed_dt)

      allow(ZfsMgmt).to receive(:zfsget).and_return({
        "tank/simple" => {
          "zfsmgmt:snapshot" => "true"
        },
        "tank/rec" => {
          "zfsmgmt:snapshot" => "recursive",
          "zfsmgmt:snapshot@source" => "local",
          "zfsmgmt:snap_prefix" => "hourly",
          "zfsmgmt:snap_timestamp" => "%F"
        },
        "tank/rec_inherited" => {
          "zfsmgmt:snapshot" => "recursive",
          "zfsmgmt:snapshot@source" => "inherited from tank/rec"
        },
        "tank/off" => {
          "zfsmgmt:snapshot" => "false"
        }
      })

      expect(ZfsMgmt).to receive(:system_com).with(
        ["zfs", "snapshot", "tank/simple@zfsmgmt-#{fixed_dt.strftime("%FT%T%z")}"],
        true
      )
      expect(ZfsMgmt).to receive(:system_com).with(
        ["zfs", "snapshot", "-r", "tank/rec@hourly-2026-11-18"],
        true
      )

      ZfsMgmt.snapshot_create(noop: true, filter: "^tank/")
    end
  end

  describe ".zfs_send_com, .mbuffer_command, and .pv_command" do
    before do
      ZfsMgmt.global_options = {
        zfs_binary: "zfs",
        mbuffer_binary: "mbuffer"
      }
    end

    it "constructs zfs_send_com with CLI and property flags" do
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        verbose: "send",
        raw: true,
        props: false
      )
      props = {
        "zfsmgmt:send_props" => "true",
        "zfsmgmt:send_holds" => "on",
        "zfsmgmt:send_compressed" => "true"
      }
      com = ZfsMgmt.zfs_send_com(opts, props, ["-i", '"@snap1"'], "tank/fs@snap2")
      expect(com).to eq(["zfs", "send", "-v", "-P", "-c", "-h", "-w", "-i", '"@snap1"', '"tank/fs@snap2"', "|"])
    end

    it "wraps zfs_send_com in ssh with remote mbuffer when command_prefix is given" do
      com = ZfsMgmt.zfs_send_com(
        {},
        {"zfsmgmt:send_compressed" => "true"},
        ["-i", '"@snap1"'],
        "tank/fs@snap2",
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"]
      )
      expect(com).to eq([
        "ssh", "-o", "BatchMode=yes", "srchost",
        '\'zfs send -c -i "@snap1" "tank/fs@snap2" | mbuffer -q\'',
        "|"
      ])
    end

    it "estimates send size via command_prefix when provided" do
      expect(ZfsMgmt).to receive(:`).with("ssh -o BatchMode=yes srchost 'zfs send -n -P \"tank/fs@snap2\"' 2>&1")
        .and_return("size\t4096\n")
      expect(ZfsMgmt.zfs_send_estimate(
        ["zfs", "send", '"tank/fs@snap2"', "|"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"]
      )).to eq(4096)
    end

    it "constructs mbuffer_command with quiet and size flags and selects verbose mbuffer side" do
      expect(ZfsMgmt.mbuffer_command({mbuffer_size: "1G"})).to eq(["mbuffer", "-q", "-m", "1G", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer"})).to eq(["mbuffer", "|"])

      # Local send (single mbuffer on send side)
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer"}, nil, side: :send, remote: false)).to eq(["mbuffer", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer_send"}, nil, side: :send, remote: false)).to eq(["mbuffer", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer_recv"}, nil, side: :send, remote: false)).to eq(["mbuffer", "-q", "|"])

      # Remote send (two mbuffers: send side and remote recv side)
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer"}, nil, side: :send, remote: true)).to eq(["mbuffer", "-q", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer"}, nil, side: :recv, remote: true)).to eq(["mbuffer", "|"])

      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer_send"}, nil, side: :send, remote: true)).to eq(["mbuffer", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer_send"}, nil, side: :recv, remote: true)).to eq(["mbuffer", "-q", "|"])

      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer_recv"}, nil, side: :send, remote: true)).to eq(["mbuffer", "-q", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "mbuffer_recv"}, nil, side: :recv, remote: true)).to eq(["mbuffer", "|"])

      # Other verbose modes keep -q on both sides
      expect(ZfsMgmt.mbuffer_command({verbose: "send"}, nil, side: :send, remote: false)).to eq(["mbuffer", "-q", "|"])
      expect(ZfsMgmt.mbuffer_command({verbose: "send"}, nil, side: :recv, remote: true)).to eq(["mbuffer", "-q", "|"])
    end

    it "constructs pv_command with and without size estimate" do
      expect(ZfsMgmt.pv_command({pv_binary: "pv"}, 123_456)).to eq(["pv", "-prb", "-e", "-s", 123_456, "|"])
      expect(ZfsMgmt.pv_command({pv_binary: "pv"}, nil)).to eq(["pv", "-prb", "|"])
    end
  end

  describe ".zfs_send additional scenarios" do
    let(:zfs) { "tank/sub/fs" }
    let(:snaps) do
      {
        "tank/sub/fs@snap1" => {"creation" => 1000},
        "tank/sub/fs@snap2" => {"creation" => 2000}
      }
    end

    around do |example|
      Dir.mktmpdir do |tmpdir|
        ZfsMgmt.global_options = {
          state_db: File.join(tmpdir, "send_state.pstore"),
          zfs_binary: "zfs",
          mbuffer_binary: "mbuffer"
        }
        example.run
      end
    end

    it "sends initial snapshot and incremental update when destination is missing and destination is inherited" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "inherited from tank",
        "zfsmgmt:send_intermediary" => "true"
      }
      # Inherited destination path: File.join("backup/dest", "tank", "/sub/fs") -> "backup/dest/tank/sub/fs"
      dest = "backup/dest/tank/sub/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("dataset does not exist: #{dest}"))

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      # First system_com: initial send of oldest snapshot (snap1)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", '"tank/sub/fs@snap1"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{dest}\""
      ]).ordered.and_return(status_ok)

      # Then zfs_send checks remote snapshots and sends incremental (-I) to snap2
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-I", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{dest}\""
      ]).ordered.and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "logs an error and aborts send when checking destination fails with a non-missing ZfsGetError" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local"
      }
      dest = "backup/dest/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsGetError.new("ssh connection failed"))
      expect(ZfsMgmt.logger).to receive(:error).with("unable to check remote filesystem #{dest}")
      expect(ZfsMgmt).not_to receive(:system_com)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "resumes an interrupted receive when receive_resume_token is present on destination" do
      props = {
        "zfsmgmt:destination" => "backup/pool",
        "zfsmgmt:destination@source" => "local"
      }
      dest = "backup/pool/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: []).and_return({
        dest => {"receive_resume_token" => "1-abc-token"}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-t", "1-abc-token", "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{dest}\""
      ]).and_return(status_ok)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "uses base destination for zfs recv -d and strips first path element for zfsget checks when discard_first is enabled" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "inherited from tank",
        "zfsmgmt:recv_discard_first" => "true"
      }
      check_dest = "backup/dest/sub/fs"
      recv_target = "backup/dest"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: check_dest, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("dataset does not exist: #{check_dest}"))

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", '"tank/sub/fs@snap1"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "-d", "\"#{recv_target}\""
      ]).ordered.and_return(status_ok)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: check_dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{check_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "-d", "\"#{recv_target}\""
      ]).ordered.and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "allows CLI discard_first: false to override zfsmgmt:recv_discard_first=true" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "inherited from tank",
        "zfsmgmt:recv_discard_first" => "true"
      }
      dest = "backup/dest/tank/sub/fs"
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(discard_first: false)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: []).and_return({
        dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      ZfsMgmt.zfs_send(opts, zfs, props, snaps)
    end

    it "enforces CLI > config > ZFS user property precedence in .zfs_send" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "excludes" => ["mountpoint"],
        "overrides" => {"readonly" => "on"},
        "zfs" => {
          "tank/sub/fs" => {
            "destination" => "config/dest",
            "remote" => "config@host",
            "send_intermediary" => true,
            "recv_unmount" => true
          }
        }
      )

      props = {
        "zfsmgmt:destination" => "zfs/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:remote" => "zfs@host",
        "zfsmgmt:send_intermediary" => "false",
        "zfsmgmt:send_compressed" => "true"
      }

      # CLI overrides remote and intermediary, while config overrides destination & unmount,
      # and ZFS property supplies send_compressed (since config didn't set it).
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        remote: "cli@host",
        intermediary: false
      )
      dest = "config/dest/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: ["ssh", "-o", "BatchMode=yes", "cli@host"]).and_return({
        dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "cli@host"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-c", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "ssh", "-o", "BatchMode=yes", "cli@host",
        "'mbuffer -q | zfs recv -s -u -x mountpoint -o readonly=on \"#{dest}\"'"
      ]).and_return(status_ok)

      ZfsMgmt.zfs_send(opts, zfs, props, snaps)
    end

    it "applies merged per-zfs excludes and overrides with ** knockouts in .zfs_send" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "excludes" => %w[mountpoint sharenfs],
        "overrides" => {"canmount" => "noauto", "readonly" => "on"},
        "zfs" => {
          "tank/sub/fs" => {
            "destination" => "config/dest",
            "excludes" => %w[**sharenfs quota],
            "overrides" => {"canmount" => "**", "compression" => "zstd"}
          }
        }
      )

      props = {
        "type" => "filesystem",
        "zfsmgmt:excludes" => "sharesmb",
        "zfsmgmt:overrides" => "atime=off"
      }
      dest = "config/dest/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: []).and_return({dest => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        option: ["atime=**"]
      )

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s",
        "-x", "sharesmb", "-x", "mountpoint", "-x", "quota",
        "-o", "readonly=on", "-o", "compression=zstd",
        "\"#{dest}\""
      ]).and_return(status_ok)

      ZfsMgmt.zfs_send(opts, zfs, props, snaps)
    end

    it "supports hostname:path and user@hostname:path destinations in .zfs_send without remote option" do
      props = {
        "zfsmgmt:destination" => "zfs_recv@drhost:backup/pool",
        "zfsmgmt:destination@source" => "local"
      }
      dest = "backup/pool/fs"

      expect(ZfsMgmt.logger).not_to receive(:warn).with(/remote option is deprecated/)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: ["ssh", "-o", "BatchMode=yes", "zfs_recv@drhost"]).and_return({
        dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "zfs_recv@drhost"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "ssh", "-o", "BatchMode=yes", "zfs_recv@drhost",
        "'mbuffer -q | zfs recv -s \"#{dest}\"'"
      ]).and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "supports [user@]host:destination with discard_first" do
      props = {
        "zfsmgmt:destination" => "drhost:backup/dest",
        "zfsmgmt:destination@source" => "inherited from tank",
        "zfsmgmt:recv_discard_first" => "true",
        "zfsmgmt:remote" => "ignored@oldhost"
      }
      check_dest = "backup/dest/sub/fs"
      recv_target = "backup/dest"

      expect(ZfsMgmt.logger).to receive(:warn).with(/remote option is deprecated/)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: check_dest, command_prefix: ["ssh", "-o", "BatchMode=yes", "drhost"])
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("dataset does not exist: #{check_dest}"))

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", '"tank/sub/fs@snap1"', "|",
        "mbuffer", "-q", "|",
        "ssh", "-o", "BatchMode=yes", "drhost",
        "'mbuffer -q | zfs recv -s -d \"#{recv_target}\"'"
      ]).ordered.and_return(status_ok)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: check_dest,
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "drhost"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{check_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "ssh", "-o", "BatchMode=yes", "drhost",
        "'mbuffer -q | zfs recv -s -d \"#{recv_target}\"'"
      ]).ordered.and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "does not let deprecated remote override an explicit host in destination" do
      props = {
        "zfsmgmt:destination" => "explicit@host:backup/pool",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:remote" => "deprecated@host"
      }
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(remote: "cli@host")
      dest = "backup/pool/fs"

      expect(ZfsMgmt.logger).to receive(:warn).with(/remote option is deprecated/).at_least(:once)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: ["ssh", "-o", "BatchMode=yes", "explicit@host"]).and_return({
        dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "explicit@host"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      ZfsMgmt.zfs_send(opts, zfs, props, snaps)
    end

    it "sends to multiple comma-separated destinations independently with isolated SSH remotes and state DB entries" do
      props = {
        "zfsmgmt:destination" => "backup/pool, zfs_recv@drhost:offsite/pool",
        "zfsmgmt:destination@source" => "local"
      }
      local_dest = "backup/pool/fs"
      remote_dest = "offsite/pool/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_dest, command_prefix: []).and_return({
        local_dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{local_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: remote_dest, command_prefix: ["ssh", "-o", "BatchMode=yes", "zfs_recv@drhost"]).and_return({
        remote_dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: remote_dest,
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "zfs_recv@drhost"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{remote_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{local_dest}\""
      ]).ordered.and_return(status_ok)

      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "ssh", "-o", "BatchMode=yes", "zfs_recv@drhost",
        "'mbuffer -q | zfs recv -s \"#{remote_dest}\"'"
      ]).ordered.and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)

      entries = ZfsMgmt.send_state_entries
      expect(entries.keys).to contain_exactly(
        "tank/sub/fs -> backup/pool/fs",
        "tank/sub/fs -> zfs_recv@drhost:offsite/pool/fs"
      )
      expect(entries["tank/sub/fs -> backup/pool/fs"]["exit"]).to eq(0)
      expect(entries["tank/sub/fs -> zfs_recv@drhost:offsite/pool/fs"]["exit"]).to eq(0)
    end

    it "sends to multiple destinations from TOML config array and continues when one destination fails" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {
          "tank/sub" => {
            "destination" => ["drhost:offsite/dest", "backup/dest"]
          }
        }
      )

      remote_dest = "offsite/dest/sub/fs"
      local_dest = "backup/dest/sub/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: remote_dest, command_prefix: ["ssh", "-o", "BatchMode=yes", "drhost"])
        .and_raise(ZfsMgmt::ZfsGetError.new("ssh failed"))
      expect(ZfsMgmt.logger).to receive(:error).with("unable to check remote filesystem #{remote_dest}")

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_dest, command_prefix: []).and_return({
        local_dest => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_dest,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{local_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{local_dest}\""
      ]).and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, {}, snaps)

      entries = ZfsMgmt.send_state_entries
      expect(entries.keys).to eq(["tank/sub/fs -> backup/dest/sub/fs"])
      expect(entries["tank/sub/fs -> backup/dest/sub/fs"]["exit"]).to eq(0)
    end

    it "supports multiple inherited destinations with discard_first and records failed exit status independently" do
      props = {
        "zfsmgmt:destination" => "backup/dest,drhost:offsite/dest",
        "zfsmgmt:destination@source" => "inherited from tank",
        "zfsmgmt:recv_discard_first" => "true"
      }

      check_local = "backup/dest/sub/fs"
      recv_local = "backup/dest"
      check_remote = "offsite/dest/sub/fs"
      recv_remote = "offsite/dest"

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: check_local, command_prefix: []).and_return({
        check_local => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: check_local,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{check_local}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_fail = instance_double(Process::Status, success?: false, exitstatus: 1)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "-d", "\"#{recv_local}\""
      ]).ordered.and_return(status_fail)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: check_remote, command_prefix: ["ssh", "-o", "BatchMode=yes", "drhost"]).and_return({
        check_remote => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: check_remote,
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "drhost"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{check_remote}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "ssh", "-o", "BatchMode=yes", "drhost",
        "'mbuffer -q | zfs recv -s -d \"#{recv_remote}\"'"
      ]).ordered.and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, props, snaps)

      entries = ZfsMgmt.send_state_entries
      expect(entries["tank/sub/fs -> backup/dest/sub/fs"]["exit"]).to eq(1)
      expect(entries["tank/sub/fs -> drhost:offsite/dest/sub/fs"]["exit"]).to eq(0)
    end

    it "applies CLI --remote only to destinations without an explicit host and warns once" do
      props = {
        "zfsmgmt:destination" => "backup/pool,explicit@host:offsite/pool",
        "zfsmgmt:destination@source" => "local"
      }
      opts = Thor::CoreExt::HashWithIndifferentAccess.new(remote: "cli@host")

      expect(ZfsMgmt.logger).to receive(:warn).with(/remote option is deprecated \(CLI --remote\)/).once

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: "backup/pool/fs", command_prefix: ["ssh", "-o", "BatchMode=yes", "cli@host"]).and_return({
        "backup/pool/fs" => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: "backup/pool/fs",
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "cli@host"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "backup/pool/fs@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: "offsite/pool/fs", command_prefix: ["ssh", "-o", "BatchMode=yes", "explicit@host"]).and_return({
        "offsite/pool/fs" => {}
      })
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: "offsite/pool/fs",
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "explicit@host"],
        properties: ["creation", "userrefs"]
      ).and_return({
        "offsite/pool/fs@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      ZfsMgmt.zfs_send(opts, zfs, props, snaps)
    end

    it "passes merged ssh_config options to both zfsget and zfs recv ssh invocations and honors ** knockouts" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "ssh_config" => {"Compression" => "on", "ConnectTimeout" => "10"},
        "zfs" => {
          "tank/sub" => {
            "destination" => "drhost:backup/dest",
            "ssh_config" => {"BatchMode" => "no", "Compression" => "yes"}
          }
        }
      )

      dest = "backup/dest/sub/fs"
      expected_ssh = [
        "ssh",
        "-o", "ServerAliveInterval=60",
        "-o", "ConnectTimeout=10",
        "-o", "BatchMode=no",
        "-o", "Compression=yes",
        "drhost"
      ]

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: expected_ssh).and_return({dest => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: expected_ssh,
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        *expected_ssh,
        "'mbuffer -q | zfs recv -s \"#{dest}\"'"
      ]).and_return(status_ok)

      ZfsMgmt.zfs_send({}, zfs, {"zfsmgmt:ssh_config" => "ServerAliveInterval=60"}, snaps)
    end

    it "applies mbuffer and mbuffer_size precedence (CLI > per-zfs > top-level > ZFS props > default) in .zfs_send" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "mbuffer" => false,
        "mbuffer_size" => "256M",
        "zfs" => {
          "tank/sub" => {
            "destination" => "drhost:backup/dest",
            "mbuffer" => true,
            "mbuffer_size" => "1G"
          }
        }
      )

      dest = "backup/dest/sub/fs"
      expected_ssh = ["ssh", "-o", "BatchMode=yes", "drhost"]

      allow(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: expected_ssh).and_return({dest => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: expected_ssh,
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      # Per-dataset config (mbuffer: true, mbuffer_size: 1G) overrides top-level (mbuffer: false, mbuffer_size: 256M)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "-m", "1G", "|",
        *expected_ssh,
        "'mbuffer -q -m 1G | zfs recv -s \"#{dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({}, zfs, {"zfsmgmt:mbuffer" => "false", "zfsmgmt:mbuffer_size" => "64M"}, snaps)

      # CLI --no-mbuffer overrides per-dataset mbuffer = true
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        *expected_ssh,
        "'zfs recv -s \"#{dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({mbuffer: false}, zfs, {}, snaps)

      # When config omits mbuffer, ZFS user property zfsmgmt:mbuffer=false disables mbuffer
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {"tank/sub" => {"destination" => "drhost:backup/dest"}}
      )
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        *expected_ssh,
        "'zfs recv -s \"#{dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({}, zfs, {"zfsmgmt:mbuffer" => "false"}, snaps)
    end

    it "applies --verbose mbuffer, mbuffer_send, and mbuffer_recv to the selected mbuffer invocation(s) in .zfs_send" do
      local_props = {"zfsmgmt:destination" => "backup/pool", "zfsmgmt:destination@source" => "local"}
      local_dest = "backup/pool/fs"
      allow(ZfsMgmt).to receive(:zfsget).with(zfs: local_dest, command_prefix: []).and_return({local_dest => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_dest, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{local_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}})

      remote_props = {"zfsmgmt:destination" => "drhost:offsite/pool", "zfsmgmt:destination@source" => "local"}
      remote_dest = "offsite/pool/fs"
      expected_ssh = ["ssh", "-o", "BatchMode=yes", "drhost"]
      allow(ZfsMgmt).to receive(:zfsget).with(zfs: remote_dest, command_prefix: expected_ssh).and_return({remote_dest => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: remote_dest, types: ["snapshot"], command_prefix: expected_ssh, properties: ["creation", "userrefs"]
      ).and_return({"#{remote_dest}@snap1" => {"creation" => 1000, "userrefs" => 0}})

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)

      # Local send with --verbose mbuffer: sole mbuffer omits -q
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "|",
        "zfs", "recv", "-s", "\"#{local_dest}\""
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer"}, zfs, local_props, snaps)

      # Local send with --verbose mbuffer_send omits -q; mbuffer_recv keeps -q
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "|",
        "zfs", "recv", "-s", "\"#{local_dest}\""
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer_send"}, zfs, local_props, snaps)

      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{local_dest}\""
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer_recv"}, zfs, local_props, snaps)

      # Remote send with --verbose mbuffer: send-side keeps -q, remote recv-side omits -q
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        *expected_ssh,
        "'mbuffer | zfs recv -s \"#{remote_dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer"}, zfs, remote_props, snaps)

      # Remote send with --verbose mbuffer_send: send-side omits -q, remote recv-side keeps -q
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "|",
        *expected_ssh,
        "'mbuffer -q | zfs recv -s \"#{remote_dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer_send"}, zfs, remote_props, snaps)

      # Remote send with --verbose mbuffer_recv: send-side keeps -q, remote recv-side omits -q
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        *expected_ssh,
        "'mbuffer | zfs recv -s \"#{remote_dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer_recv"}, zfs, remote_props, snaps)

      # Multi-destination (local + remote) with --verbose mbuffer
      mixed_props = {
        "zfsmgmt:destination" => "backup/pool,drhost:offsite/pool",
        "zfsmgmt:destination@source" => "local"
      }
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "|",
        "zfs", "recv", "-s", "\"#{local_dest}\""
      ]).ordered.and_return(status_ok)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', '"tank/sub/fs@snap2"', "|",
        "mbuffer", "-q", "|",
        *expected_ssh,
        "'mbuffer | zfs recv -s \"#{remote_dest}\"'"
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_send({verbose: "mbuffer"}, zfs, mixed_props, snaps)
    end

    it "omits BatchMode when knocked out via BatchMode=** in zfsmgmt:ssh_config or config" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {
          "tank/sub/fs" => {
            "destination" => "drhost:backup/dest",
            "ssh_config" => {"BatchMode" => "**", "ConnectTimeout" => "15"}
          }
        }
      )

      dest = "backup/dest/fs"
      expected_ssh = ["ssh", "-o", "ConnectTimeout=15", "drhost"]

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: expected_ssh).and_return({dest => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest,
        types: ["snapshot"],
        command_prefix: expected_ssh,
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{dest}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      ZfsMgmt.zfs_send({}, zfs, {}, snaps)
    end
  end

  describe ".parse_destination, .parse_destinations, and .format_destination" do
    it "parses local, hostname:path, and user@hostname:path destinations" do
      expect(ZfsMgmt.parse_destination(nil)).to eq([nil, nil])
      expect(ZfsMgmt.parse_destination("zpool/zfs/zfs2/etc")).to eq([nil, "zpool/zfs/zfs2/etc"])
      expect(ZfsMgmt.parse_destination("hostname:zpool/zfs/zfs2/etc")).to eq(["hostname", "zpool/zfs/zfs2/etc"])
      expect(ZfsMgmt.parse_destination("user@hostname:zpool/zfs/zfs2/etc")).to eq(["user@hostname", "zpool/zfs/zfs2/etc"])
      expect(ZfsMgmt.parse_destination("hostname:")).to eq(["hostname", ""])
      expect(ZfsMgmt.parse_destination("user@hostname:")).to eq(["user@hostname", ""])
    end

    it "parses comma-separated strings and arrays into deduplicated destination lists" do
      expect(ZfsMgmt.parse_destinations(nil)).to eq([])
      expect(ZfsMgmt.parse_destinations("")).to eq([])
      expect(ZfsMgmt.parse_destinations("backup/a, drhost:offsite/a, backup/a")).to eq(["backup/a", "drhost:offsite/a"])
      expect(ZfsMgmt.parse_destinations(["backup/a", " drhost:offsite/a ", ""])).to eq(["backup/a", "drhost:offsite/a"])
    end

    it "formats destinations with optional remote prefix" do
      expect(ZfsMgmt.format_destination(nil, "zpool/ds")).to eq("zpool/ds")
      expect(ZfsMgmt.format_destination("", "zpool/ds")).to eq("zpool/ds")
      expect(ZfsMgmt.format_destination("host", "zpool/ds")).to eq("host:zpool/ds")
      expect(ZfsMgmt.format_destination("user@host", "zpool/ds")).to eq("user@host:zpool/ds")
    end
  end

  describe ".zfs_send_all" do
    it "skips received filesystems, non-local replicated descendants, and filesystems without destination" do
      snaps = {"tank/valid@s1" => {"creation" => 1000}}
      received = ZfsMgmt::Zfs.from_zfs_props("tank/received", {
        "zfsmgmt:send" => "true", "zfsmgmt:send@source" => "received",
        "zfsmgmt:destination" => "b/p", "zfsmgmt:destination@source" => "received"
      })
      rep_child = ZfsMgmt::Zfs.from_zfs_props("tank/rep_child", {
        "zfsmgmt:send" => "true", "zfsmgmt:send@source" => "inherited from tank",
        "zfsmgmt:send_replicate" => "true", "zfsmgmt:send_replicate@source" => "inherited from tank",
        "zfsmgmt:destination" => "b/p", "zfsmgmt:destination@source" => "inherited from tank"
      })
      nodest = ZfsMgmt::Zfs.from_zfs_props("tank/nodest", {
        "zfsmgmt:send" => "true", "zfsmgmt:send@source" => "local"
      })
      valid = ZfsMgmt::Zfs.from_zfs_props("tank/valid", {
        "zfsmgmt:send" => "true", "zfsmgmt:send@source" => "local",
        "zfsmgmt:destination" => "b/p", "zfsmgmt:destination@source" => "local"
      })
      valid.snapshots = snaps

      allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([received, rep_child, nodest, valid])

      expect(ZfsMgmt).not_to receive(:zfsget)
      expect(ZfsMgmt).to receive(:zfs_send).once.with({filter: ".+"}, valid)

      ZfsMgmt.zfs_send_all({filter: ".+"})
      expect(received.snapshots_loaded?).to eq(false)
      expect(rep_child.snapshots_loaded?).to eq(false)
      expect(nodest.snapshots_loaded?).to eq(false)
    end
  end

  describe ".zfs_recv" do
    let(:local_ds) { "backup/sub/fs" }
    let(:source_snaps) do
      {
        "tank/sub/fs@snap1" => {"creation" => 1000, "userrefs" => 0},
        "tank/sub/fs@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
    end

    around do |example|
      Dir.mktmpdir do |tmpdir|
        ZfsMgmt.global_options = {
          state_db: File.join(tmpdir, "send_state.pstore"),
          zfs_binary: "zfs",
          mbuffer_binary: "mbuffer"
        }
        example.run
      end
    end

    it "receives initial and incremental snapshots from a remote source over ssh and records recv state" do
      props = {
        "zfsmgmt:source" => "zfs_send@srchost:tank",
        "zfsmgmt:source@source" => "inherited from backup",
        "zfsmgmt:send_compressed" => "true",
        "zfsmgmt:recv_unmount" => "true"
      }
      src_path = "tank/sub/fs"
      expected_ssh = ["ssh", "-o", "BatchMode=yes", "zfs_send@srchost"]
      snaps = {
        "#{src_path}@snap1" => {"creation" => 1000, "userrefs" => 0},
        "#{src_path}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path,
        types: ["snapshot"],
        command_prefix: expected_ssh,
        properties: ["creation", "userrefs"]
      ).and_return(snaps)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("dataset does not exist: #{local_ds}"))

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        *expected_ssh,
        "'zfs send -c \"#{src_path}@snap1\" | mbuffer -q'",
        "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "-u", "\"#{local_ds}\""
      ]).ordered.and_return(status_ok)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{local_ds}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      expect(ZfsMgmt).to receive(:system_com).with([
        *expected_ssh,
        "'zfs send -c -i \"@snap1\" \"#{src_path}@snap2\" | mbuffer -q'",
        "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "-u", "\"#{local_ds}\""
      ]).ordered.and_return(status_ok)

      ZfsMgmt.zfs_recv({}, local_ds, props)

      entries = ZfsMgmt.send_state_entries
      key = "zfs_send@srchost:#{src_path} -> #{local_ds}"
      expect(entries.keys).to eq([key])
      expect(entries[key]["operation"]).to eq("recv")
      expect(entries[key]["source"]).to eq("zfs_send@srchost:#{src_path}")
      expect(entries[key]["destination"]).to eq(local_ds)
      expect(entries[key]["exit"]).to eq(0)
    end

    it "receives from a local source without ssh wrapping" do
      props = {
        "zfsmgmt:source" => "tank/sub/fs",
        "zfsmgmt:source@source" => "local"
      }
      src_path = "tank/sub/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return(source_snaps)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: []).and_return({local_ds => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{local_ds}@snap1" => {"creation" => 1000, "userrefs" => 0}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', "\"#{src_path}@snap2\"", "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{local_ds}\""
      ]).and_return(status_ok)

      ZfsMgmt.zfs_recv({}, local_ds, props)
    end

    it "resumes an interrupted local receive when receive_resume_token is present" do
      props = {
        "zfsmgmt:source" => "srchost:tank/sub/fs",
        "zfsmgmt:source@source" => "local"
      }
      src_path = "tank/sub/fs"
      expected_ssh = ["ssh", "-o", "BatchMode=yes", "srchost"]

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path,
        types: ["snapshot"],
        command_prefix: expected_ssh,
        properties: ["creation", "userrefs"]
      ).and_return(source_snaps)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: []).and_return({
        local_ds => {"receive_resume_token" => "1-resume-token"}
      })

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        *expected_ssh,
        "'zfs send -t 1-resume-token | mbuffer -q'",
        "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{local_ds}\""
      ]).and_return(status_ok)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds,
        types: ["snapshot"],
        command_prefix: [],
        properties: ["creation", "userrefs"]
      ).and_return({
        "#{local_ds}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      ZfsMgmt.zfs_recv({}, local_ds, props)
    end

    it "supports --verbose mbuffer, mbuffer_send, mbuffer_recv, pv, and ssh_config on remote zfs_recv" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "ssh_config" => {"Compression" => "yes"},
        "zfs" => {
          "backup/sub/fs" => {
            "source" => "srchost:tank/sub/fs",
            "mbuffer_size" => "512M"
          }
        }
      )
      src_path = "tank/sub/fs"
      expected_ssh = ["ssh", "-o", "BatchMode=yes", "-o", "Compression=yes", "srchost"]

      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path, types: ["snapshot"], command_prefix: expected_ssh, properties: ["creation", "userrefs"]
      ).and_return(source_snaps)
      allow(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: []).and_return({local_ds => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{local_ds}@snap1" => {"creation" => 1000, "userrefs" => 0}})

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)

      # --verbose mbuffer makes local receiving mbuffer verbose while remote send-side stays quiet
      expect(ZfsMgmt).to receive(:system_com).with([
        *expected_ssh,
        "'zfs send -i \"@snap1\" \"#{src_path}@snap2\" | mbuffer -q -m 512M'",
        "|",
        "mbuffer", "-m", "512M", "|",
        "zfs", "recv", "-s", "\"#{local_ds}\""
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_recv({verbose: "mbuffer"}, local_ds, {})

      # --verbose mbuffer_send makes remote send-side mbuffer verbose
      expect(ZfsMgmt).to receive(:system_com).with([
        *expected_ssh,
        "'zfs send -i \"@snap1\" \"#{src_path}@snap2\" | mbuffer -m 512M'",
        "|",
        "mbuffer", "-q", "-m", "512M", "|",
        "zfs", "recv", "-s", "\"#{local_ds}\""
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_recv({verbose: "mbuffer_send"}, local_ds, {})

      # --verbose pv estimates over ssh and inserts pv
      expect(ZfsMgmt).to receive(:`).with("ssh -o BatchMode=yes -o Compression=yes srchost 'zfs send -n -P -i \"@snap1\" \"#{src_path}@snap2\"' 2>&1")
        .and_return("size\t2048\n")
      expect(ZfsMgmt).to receive(:system_com).with([
        *expected_ssh,
        "'zfs send -i \"@snap1\" \"#{src_path}@snap2\" | mbuffer -q -m 512M'",
        "|",
        "mbuffer", "-q", "-m", "512M", "|",
        "pv", "-prb", "-e", "-s", 2048, "|",
        "zfs", "recv", "-s", "\"#{local_ds}\""
      ]).ordered.and_return(status_ok)
      ZfsMgmt.zfs_recv({verbose: "pv", pv_binary: "pv"}, local_ds, {})
    end

    it "supports discard_first, noop, and already-synced skip in .zfs_recv" do
      props = {
        "zfsmgmt:source" => "tank/sub/fs",
        "zfsmgmt:source@source" => "local",
        "zfsmgmt:recv_discard_first" => "true"
      }
      src_path = "tank/sub/fs"

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return(source_snaps)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: []).and_return({local_ds => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{local_ds}@snap1" => {"creation" => 1000, "userrefs" => 0}})

      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', "\"#{src_path}@snap2\"", "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "-n", "-d", '"backup"'
      ]).and_return(status_ok)

      ZfsMgmt.zfs_recv(Thor::CoreExt::HashWithIndifferentAccess.new(noop: true), local_ds, props)
      expect(ZfsMgmt.send_state_entries).to be_empty

      # Already up to date
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return(source_snaps)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: []).and_return({local_ds => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{local_ds}@snap2" => {"creation" => 2000, "userrefs" => 0}})

      expect(ZfsMgmt).not_to receive(:system_com)
      ZfsMgmt.zfs_recv({}, local_ds, props)
    end

    it "logs errors and aborts cleanly when source snapshots or local dataset checks fail" do
      props = {"zfsmgmt:source" => "srchost:tank/sub/fs", "zfsmgmt:source@source" => "local"}

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: "tank/sub/fs",
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"],
        properties: ["creation", "userrefs"]
      ).and_raise(ZfsMgmt::ZfsGetError.new("ssh failed"))
      expect(ZfsMgmt.logger).to receive(:error).with("unable to get source snapshot information for tank/sub/fs")
      expect(ZfsMgmt).not_to receive(:system_com)
      ZfsMgmt.zfs_recv({}, local_ds, props)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: "tank/sub/fs",
        types: ["snapshot"],
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"],
        properties: ["creation", "userrefs"]
      ).and_return(source_snaps)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsGetError.new("local zfs error"))
      expect(ZfsMgmt.logger).to receive(:error).with("unable to check local filesystem #{local_ds}")
      ZfsMgmt.zfs_recv({}, local_ds, props)
    end
  end

  describe ".zfs_recv_all" do
    before do
      ZfsMgmt.global_options = {zfs_binary: "zfs", mbuffer_binary: "mbuffer"}
    end

    it "enumerates source descendants via zfs_list_datasets for recv=true, discovers missing local children and volumes, and deduplicates existing descendants" do
      local_datasets = {
        "backup/received" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "received",
          "zfsmgmt:source" => "tank/p", "zfsmgmt:source@source" => "received"
        },
        "backup/rep_child" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "inherited from backup",
          "zfsmgmt:send_replicate" => "true", "zfsmgmt:send_replicate@source" => "inherited from backup",
          "zfsmgmt:source" => "tank/p", "zfsmgmt:source@source" => "inherited from backup"
        },
        "backup/nosrc" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "local"
        },
        "backup/valid" => {
          "type" => "filesystem",
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:source" => "srchost:tank/p/valid", "zfsmgmt:source@source" => "local"
        },
        "backup/valid/existing" => {
          "type" => "filesystem",
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "inherited from backup/valid",
          "zfsmgmt:source" => "srchost:tank/p/valid", "zfsmgmt:source@source" => "inherited from backup/valid"
        }
      }

      expect(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return(local_datasets)
      expect(ZfsMgmt.logger).to receive(:error).with("backup/nosrc: you must specify a source zfs path via the user property zfsmgmt:source, skipping")

      expect(ZfsMgmt).to receive(:zfs_list_datasets).once.with(
        zfs: "tank/p/valid",
        types: ["filesystem", "volume"],
        recursive: true,
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"]
      ).and_return({
        "tank/p/valid" => "filesystem",
        "tank/p/valid/existing" => "filesystem",
        "tank/p/valid/newchild" => "filesystem",
        "tank/p/valid/newzvol" => "volume"
      })

      received_targets = []
      expect(ZfsMgmt).to receive(:zfs_recv).exactly(4).times do |_opts, zfs_obj|
        received_targets << [zfs_obj.name, zfs_obj.source, zfs_obj.type]
      end

      ZfsMgmt.zfs_recv_all({filter: ".+"})

      expect(received_targets).to eq([
        ["backup/valid", "srchost:tank/p/valid", "filesystem"],
        ["backup/valid/existing", "srchost:tank/p/valid/existing", "filesystem"],
        ["backup/valid/newchild", "srchost:tank/p/valid/newchild", "filesystem"],
        ["backup/valid/newzvol", "srchost:tank/p/valid/newzvol", "volume"]
      ])
    end

    it "discovers descendants from config-only roots and respects recv=false opt-outs in ZFS props and TOML config" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {
          "backup/prod" => {
            "recv" => true,
            "source" => "srchost:tank/prod"
          },
          "backup/prod/excluded_cfg" => {
            "recv" => false
          }
        }
      )

      local_datasets = {
        "backup/zfsroot" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:source" => "srchost:ztank/zfsroot", "zfsmgmt:source@source" => "local"
        },
        "backup/zfsroot/excluded_zfs" => {
          "zfsmgmt:recv" => "false", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:source" => "srchost:ztank/zfsroot", "zfsmgmt:source@source" => "inherited from backup/zfsroot"
        }
      }
      expect(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return(local_datasets)

      expect(ZfsMgmt).to receive(:zfs_list_datasets).once.with(
        zfs: "tank/prod",
        types: ["filesystem", "volume"],
        recursive: true,
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"]
      ).and_return({
        "tank/prod" => "filesystem",
        "tank/prod/data" => "filesystem",
        "tank/prod/excluded_cfg" => "filesystem",
        "tank/prod/excluded_cfg/grand" => "filesystem"
      })

      expect(ZfsMgmt).to receive(:zfs_list_datasets).once.with(
        zfs: "ztank/zfsroot",
        types: ["filesystem", "volume"],
        recursive: true,
        command_prefix: ["ssh", "-o", "BatchMode=yes", "srchost"]
      ).and_return({
        "ztank/zfsroot" => "filesystem",
        "ztank/zfsroot/data" => "filesystem",
        "ztank/zfsroot/excluded_zfs" => "filesystem",
        "ztank/zfsroot/excluded_zfs/grand" => "filesystem"
      })

      received_names = []
      expect(ZfsMgmt).to receive(:zfs_recv).exactly(4).times do |_opts, zfs_obj|
        received_names << [zfs_obj.name, zfs_obj.source]
      end

      ZfsMgmt.zfs_recv_all({filter: ".+"})
      expect(received_names).to eq([
        ["backup/prod", "srchost:tank/prod"],
        ["backup/prod/data", "srchost:tank/prod/data"],
        ["backup/zfsroot", "srchost:ztank/zfsroot"],
        ["backup/zfsroot/data", "srchost:ztank/zfsroot/data"]
      ])
    end

    it "does not enumerate descendants for recv=local, send_replicate=true, or CLI --replicate, and handles listing errors" do
      local_datasets = {
        "backup/local_only" => {
          "zfsmgmt:recv" => "local", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:source" => "tank/local_only", "zfsmgmt:source@source" => "local"
        },
        "backup/rep" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:send_replicate" => "true", "zfsmgmt:send_replicate@source" => "local",
          "zfsmgmt:source" => "tank/rep", "zfsmgmt:source@source" => "local"
        },
        "backup/err" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:source" => "downhost:tank/err", "zfsmgmt:source@source" => "local"
        },
        "backup/override" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "local",
          "zfsmgmt:source" => "tank/parent", "zfsmgmt:source@source" => "local"
        },
        "backup/override/sub" => {
          "zfsmgmt:recv" => "true", "zfsmgmt:recv@source" => "inherited from backup/override",
          "zfsmgmt:source" => "otherhost:other", "zfsmgmt:source@source" => "local"
        }
      }

      expect(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return(local_datasets)

      expect(ZfsMgmt).to receive(:zfs_list_datasets).with(
        zfs: "tank/err", types: ["filesystem", "volume"], recursive: true,
        command_prefix: ["ssh", "-o", "BatchMode=yes", "downhost"]
      ).and_raise(ZfsMgmt::ZfsGetError.new("ssh failed"))
      expect(ZfsMgmt.logger).to receive(:error).with("unable to list source datasets for tank/err")

      expect(ZfsMgmt).to receive(:zfs_list_datasets).with(
        zfs: "tank/parent", types: ["filesystem", "volume"], recursive: true, command_prefix: []
      ).and_return({
        "tank/parent" => "filesystem",
        "tank/parent/sub" => "filesystem"
      })

      expect(ZfsMgmt).to receive(:zfs_list_datasets).with(
        zfs: "other", types: ["filesystem", "volume"], recursive: true,
        command_prefix: ["ssh", "-o", "BatchMode=yes", "otherhost"]
      ).and_return({
        "other" => "filesystem"
      })

      received = []
      expect(ZfsMgmt).to receive(:zfs_recv).exactly(4).times do |_opts, zfs_obj|
        received << [zfs_obj.name, zfs_obj.source]
      end

      ZfsMgmt.zfs_recv_all({filter: ".+"})
      expect(received).to eq([
        ["backup/local_only", "tank/local_only"],
        ["backup/override", "tank/parent"],
        ["backup/rep", "tank/rep"],
        ["backup/override/sub", "otherhost:other"]
      ])
    end

    it "receives a remote top-level pool and its descendants and skips sources missing a dataset path" do
      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "zfs" => {
          "backup/data" => {
            "recv" => true,
            "source" => "spin@beast.crashland:data"
          },
          "backup/bad" => {
            "recv" => true,
            "source" => "spin@beast.crashland:"
          }
        }
      )

      expect(ZfsMgmt).to receive(:zfsget).with(properties: ["all"]).and_return({
        "backup/data" => {"type" => "filesystem"}
      })
      expect(ZfsMgmt.logger).to receive(:warn).with("ignoring source 'spin@beast.crashland:' on backup/bad: missing dataset path").at_least(:once)
      expect(ZfsMgmt.logger).to receive(:error).with("backup/bad: you must specify a source zfs path via the user property zfsmgmt:source, skipping")

      expect(ZfsMgmt).to receive(:zfs_list_datasets).once.with(
        zfs: "data",
        types: ["filesystem", "volume"],
        recursive: true,
        command_prefix: ["ssh", "-o", "BatchMode=yes", "spin@beast.crashland"]
      ).and_return({
        "data" => "filesystem",
        "data/child" => "filesystem"
      })

      received = []
      expect(ZfsMgmt).to receive(:zfs_recv).twice do |_opts, zfs_obj|
        received << [zfs_obj.name, zfs_obj.source]
      end

      ZfsMgmt.zfs_recv_all({filter: ".+"})
      expect(received).to eq([
        ["backup/data", "spin@beast.crashland:data"],
        ["backup/data/child", "spin@beast.crashland:data/child"]
      ])
    end
  end

  describe ZfsMgmt::ZfsMgr::Recv do
    it "does not expose --source or --remote CLI options on recv all" do
      opts = described_class.commands["all"].options.keys.map(&:to_s)
      expect(opts).not_to include("source", "remote")
      expect(opts).to include("verbose", "mbuffer", "mbuffer_size", "hold", "hold_tag", "discard_first", "recv_state", "exclude", "option")
    end

    it "dispatches `recv all` to ZfsMgmt.zfs_recv_all with shared transfer flags" do
      allow(ZfsMgmt).to receive(:lock).and_return(nil)
      allow(ZfsMgmt).to receive(:unlock)

      expect(ZfsMgmt).to receive(:zfs_recv_all) do |opts|
        expect(opts[:filter]).to eq("^backup/")
        expect(opts[:mbuffer]).to eq(false)
        expect(opts[:verbose]).to eq("mbuffer_send")
        expect(opts[:hold]).to eq(true)
        expect(opts[:hold_tag]).to eq("pull_hold")
      end

      described_class.start(["all", "--filter", "^backup/", "--no-mbuffer", "--verbose", "mbuffer_send", "--hold", "--hold-tag", "pull_hold"])
    end

    it "no longer defines a state subcommand" do
      expect(described_class.commands.keys).not_to include("state")
      expect(described_class.subcommands).not_to include("state")
    end
  end

  describe ZfsMgmt::ZfsMgr::State do
    it "dispatches default command, `show`, `--check`, and `--filter` to send_state_show" do
      expect(ZfsMgmt).to receive(:send_state_show).with(check: false, filter: ".+")
      described_class.start([])

      expect(ZfsMgmt).to receive(:send_state_show).with(check: false, filter: ".+")
      described_class.start(["show"])

      expect(ZfsMgmt).to receive(:send_state_show).with(check: true, filter: ".+")
      described_class.start(["--check"])

      expect(ZfsMgmt).to receive(:send_state_show).with(check: true, filter: "^tank/")
      described_class.start(["--filter", "^tank/", "--check"])
    end

    it "dispatches `delete <source>` and `delete <source> <dest>` to send_state_delete" do
      expect(ZfsMgmt).to receive(:send_state_delete).with("zpool/zfs/zfssub")
      described_class.start(["delete", "zpool/zfs/zfssub"])

      expect(ZfsMgmt).to receive(:send_state_delete).with("zpool/zfs/zfssub", "backup/pool/zfssub")
      described_class.start(["delete", "zpool/zfs/zfssub", "backup/pool/zfssub"])
    end

    it "dispatches `wipe` to send_state_wipe" do
      expect(ZfsMgmt).to receive(:send_state_wipe)
      described_class.start(["wipe"])
    end

    describe "bin/zfsmgr CLI integration" do
      let(:lib_dir) { File.expand_path("../lib", __dir__) }
      let(:zfsmgr_bin) { File.expand_path("../bin/zfsmgr", __dir__) }

      def run_zfsmgr(env, *args)
        Open3.capture3(env, RbConfig.ruby, "-I", lib_dir, zfsmgr_bin, *args)
      end

      it "exposes top-level `state`, removes `send state` / `recv state`, and manages the state DB end-to-end" do
        require "open3"
        require "rbconfig"

        Dir.mktmpdir do |tmpdir|
          env = {"XDG_STATE_HOME" => tmpdir}
          db_path = File.join(tmpdir, "zfs_mgmt", "send_state.pstore")

          help_out, help_err, help_status = run_zfsmgr(env)
          expect(help_status.success?).to eq(true), "stderr: #{help_err}"
          expect(help_out).to include("zfsmgr state [SUBCOMMAND ...ARGS]")

          ts = Time.now.to_i - 600
          prev_opts = ZfsMgmt.global_options
          begin
            ZfsMgmt.global_options = {state_db: db_path}
            ZfsMgmt.record_send_state("tank/a", 0, destination: "backup/a", timestamp: ts)
            ZfsMgmt.record_send_state("prodhost:tank/b", 0, destination: "backup/b", timestamp: ts, operation: "recv")
          ensure
            ZfsMgmt.global_options = prev_opts
          end

          show_out, show_err, show_status = run_zfsmgr(env, "state")
          expect(show_status.success?).to eq(true), "stderr: #{show_err}"
          expect(show_out).to include("send")
          expect(show_out).to include("tank/a")
          expect(show_out).to include("backup/a")
          expect(show_out).to include("recv")
          expect(show_out).to include("prodhost:tank/b")
          expect(show_out).to include("backup/b")

          check_out, check_err, check_status = run_zfsmgr(env, "state", "--check")
          expect(check_status.success?).to eq(true), "stderr: #{check_err}"
          expect(check_out).to include('"zfs_send tank/a -> backup/a"')
          expect(check_out).to include('"zfs_recv prodhost:tank/b -> backup/b"')

          filter_out, filter_err, filter_status = run_zfsmgr(env, "state", "--filter", "^prodhost:", "--check")
          expect(filter_status.success?).to eq(true), "stderr: #{filter_err}"
          expect(filter_out).not_to include('"zfs_send tank/a -> backup/a"')
          expect(filter_out).to include('"zfs_recv prodhost:tank/b -> backup/b"')

          _del_out, del_err, del_status = run_zfsmgr(env, "state", "delete", "tank/a", "backup/a")
          expect(del_status.success?).to eq(true), "stderr: #{del_err}"

          after_del_out, after_del_err, after_del_status = run_zfsmgr(env, "state", "--check")
          expect(after_del_status.success?).to eq(true), "stderr: #{after_del_err}"
          expect(after_del_out).not_to include("tank/a -> backup/a")
          expect(after_del_out).to include('"zfs_recv prodhost:tank/b -> backup/b"')

          _wipe_out, wipe_err, wipe_status = run_zfsmgr(env, "state", "wipe")
          expect(wipe_status.success?).to eq(true), "stderr: #{wipe_err}"

          after_wipe_out, after_wipe_err, after_wipe_status = run_zfsmgr(env, "state")
          expect(after_wipe_status.success?).to eq(true), "stderr: #{after_wipe_err}"
          expect(after_wipe_out.strip).to eq("")

          _send_out, send_err, _send_status = run_zfsmgr(env, "send", "state")
          expect(send_err).to include('Could not find command "state"')

          _recv_out, recv_err, _recv_status = run_zfsmgr(env, "recv", "state")
          expect(recv_err).to include('Could not find command "state"')
        end
      end
    end
  end

  describe ".lock and .unlock" do
    it "returns nil when lock option is false" do
      expect(ZfsMgmt.lock({lock: false})).to be_nil
    end

    it "acquires and releases an exclusive file lock" do
      Dir.mktmpdir do |tmpdir|
        lock_file = File.join(tmpdir, "zfsmgr.lock")
        lock = ZfsMgmt.lock({lock: true, lock_file: lock_file, lock_wait: 2})
        expect(lock).to be_a(File)
        expect(File.exist?(lock_file)).to be(true)
        ZfsMgmt.unlock(lock)
        expect(lock.closed?).to be(true)
      end
    end

    it "raises Errno::ENOENT when lock file directory does not exist" do
      expect {
        ZfsMgmt.lock({lock: true, lock_file: "/nonexistent_dir_12345/zfsmgr.lock", lock_wait: 1})
      }.to raise_error(Errno::ENOENT)
    end
  end

  describe ZfsMgmt::Restic do
    describe ".valid_chain" do
      let(:snap_l0) do
        {
          "zfsmgmt:snapshot" => "tank/fs@s1",
          "zfsmgmt:level" => 0
        }
      end
      let(:snap_l1) do
        {
          "zfsmgmt:snapshot" => "tank/fs@s2",
          "zfsmgmt:parent" => "tank/fs@s1",
          "zfsmgmt:level" => 1
        }
      end
      let(:snap_broken) do
        {
          "zfsmgmt:snapshot" => "tank/fs@s3",
          "zfsmgmt:parent" => "tank/fs@missing",
          "zfsmgmt:level" => 2
        }
      end
      let(:index) do
        {
          "tank/fs@s1" => snap_l0,
          "tank/fs@s2" => snap_l1,
          "tank/fs@s3" => snap_broken
        }
      end

      it "returns the full chain when all parents exist down to level 0" do
        chain = ZfsMgmt::Restic.valid_chain(snap_l1, [snap_l0, snap_l1], index, [])
        expect(chain).to eq([snap_l1, snap_l0])
      end

      it "returns an empty array when a parent in the chain is missing" do
        chain = ZfsMgmt::Restic.valid_chain(snap_broken, [snap_l0, snap_l1, snap_broken], index, [])
        expect(chain).to eq([])
      end
    end

    describe ".backup" do
      before do
        ZfsMgmt.global_options = {"zfs_binary" => "zfs"}
      end

      it "performs an incremental restic backup, sets hold on current snapshot, and releases obsolete holds" do
        zfs_snapshots = {
          "tank/fs@old_held" => {"creation" => 1000, "userrefs" => 1},
          "tank/fs@s1" => {"creation" => 2000, "userrefs" => 1},
          "tank/fs@s2" => {"creation" => 3000, "userrefs" => 0}
        }
        zfs_obj = ZfsMgmt::Zfs.new(
          name: "tank/fs",
          restic_backup: true,
          restic_repository: "/srv/restic-repo",
          snapshots: zfs_snapshots
        )

        allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([zfs_obj])

        restic_snap_s1 = {
          "time" => "2026-11-16T12:00:00Z",
          "date_time" => DateTime.parse("2026-11-16T12:00:00Z"),
          "zfsmgmt:zfs" => "tank/fs",
          "zfsmgmt:snapshot" => "tank/fs@s1",
          "zfsmgmt:level" => 0
        }
        allow(ZfsMgmt::Restic).to receive(:restic_snapshots).and_return([
          [restic_snap_s1],
          {"tank/fs@s1" => restic_snap_s1}
        ])

        expect(ZfsMgmt).to receive(:zfs_holds).with("tank/fs@s2").and_return([])
        expect(ZfsMgmt).to receive(:zfs_hold).with("zfsmgmt_restic", "tank/fs@s2")
        expect(ZfsMgmt).to receive(:system_com) do |com|
          expect(com).to include("zfs", "send", "-w", "-h", "-p", "-i", "tank/fs@s1", "tank/fs@s2")
          expect(com).to include("restic", "backup", "--stdin", "--stdin-filename", "tank/fs")
          expect(com).to include("--repo", "/srv/restic-repo")
          expect(com).to include('"zfsmgmt:level=1"', '"zfsmgmt:parent=tank/fs@s1"')
        end
        expect(ZfsMgmt).to receive(:zfs_holds).with("tank/fs@old_held").and_return(["zfsmgmt_restic"])
        expect(ZfsMgmt).to receive(:zfs_release).with("zfsmgmt_restic", "tank/fs@old_held")

        opts = Thor::CoreExt::HashWithIndifferentAccess.new(
          filter: ".+",
          restic_binary: "restic",
          buffer: "256m",
          verbose: 1
        )
        ZfsMgmt::Restic.backup(backup_level: 2, options: opts)
      end

      it "skips backup when latest snapshot already exists in restic index" do
        zfs_snapshots = {"tank/fs@s1" => {"creation" => 1000, "userrefs" => 1}}
        zfs_obj = ZfsMgmt::Zfs.new(name: "tank/fs", restic_backup: true, snapshots: zfs_snapshots)
        allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([zfs_obj])

        restic_snap_s1 = {"zfsmgmt:snapshot" => "tank/fs@s1", "zfsmgmt:level" => 0}
        allow(ZfsMgmt::Restic).to receive(:restic_snapshots).and_return([
          [restic_snap_s1],
          {"tank/fs@s1" => restic_snap_s1}
        ])

        expect(ZfsMgmt).not_to receive(:system_com)
        ZfsMgmt::Restic.backup(backup_level: 2, options: {"filter" => ".+"})
      end
    end
  end

  describe ZfsMgmt::ZfsMgr::List do
    let(:now) { Time.new(2026, 11, 18, 12, 0, 0).to_i }

    before do
      allow(Time).to receive(:now).and_return(Time.at(now))
    end

    describe "#stale" do
      let(:stale_time) { now - (3 * 86_400) } # 3 days ago
      let(:fresh_time) { now - 3600 }         # 1 hour ago

      before do
        allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([
          ZfsMgmt::Zfs.new(name: "tank/stale", snapshots: {"tank/stale@oldsnap" => {"creation" => stale_time}}),
          ZfsMgmt::Zfs.new(name: "tank/fresh", snapshots: {"tank/fresh@newsnap" => {"creation" => fresh_time}})
        ])
      end

      it "prints a table of filesystems whose newest snapshot is older than the threshold" do
        output = capture_stdout do
          described_class.start(["stale", "--age", "1d", "--format", "table"])
        end
        expect(output).to include("tank/stale")
        expect(output).to include("oldsnap")
        expect(output).not_to include("tank/fresh")
      end

      it "prints tab-separated output when --format tab is given" do
        output = capture_stdout do
          described_class.start(["stale", "--age", "1d", "--format", "tab"])
        end
        expect(output).to eq("tank/stale\toldsnap\t#{Time.at(stale_time)}\n")
      end
    end

    describe "#holds" do
      before do
        allow(ZfsMgmt).to receive(:zfs_managed_list).and_return([
          ZfsMgmt::Zfs.new(
            name: "tank/fs",
            snapshots: {
              "tank/fs@s1" => {"creation" => 1000, "userrefs" => 0},
              "tank/fs@s2" => {"creation" => 2000, "userrefs" => 2}
            }
          )
        ])
        allow(ZfsMgmt).to receive(:zfs_holds).with("tank/fs@s2").and_return(["holdA", "holdB"])
      end

      it "prints a table of held snapshots by default" do
        output = capture_stdout do
          described_class.start(["holds"])
        end
        expect(output).to include("tank/fs@s2")
        expect(output).to include("holdA,holdB")
        expect(output).not_to include("tank/fs@s1")
      end

      it "prints zfs release commands when --format release is specified" do
        output = capture_stdout do
          described_class.start(["holds", "--format", "release"])
        end
        expect(output).to eq("zfs release holdA tank/fs@s2\nzfs release holdB tank/fs@s2\n")
      end
    end
  end

  describe ZfsMgmt::ZfsMgr::Backup do
    it "dispatches incremental, differential, and full backup commands with appropriate backup levels" do
      expect(ZfsMgmt::Restic).to receive(:backup).with(backup_level: 3, options: hash_including("level" => 3))
      described_class.start(["incremental", "--level", "3"])

      expect(ZfsMgmt::Restic).to receive(:backup).with(backup_level: 1, options: anything)
      described_class.start(["differential"])

      expect(ZfsMgmt::Restic).to receive(:backup).with(backup_level: 0, options: anything)
      described_class.start(["full"])
    end
  end

  describe "additional ZfsMgmt::ZfsMgr::Snapshot CLI commands" do
    before do
      allow(ZfsMgmt).to receive(:lock).and_return(nil)
      allow(ZfsMgmt).to receive(:unlock)
    end

    it "dispatches `snapshot destroy --noop --verbose` to ZfsMgmt.snapshot_destroy" do
      expect(ZfsMgmt).to receive(:snapshot_destroy).with(noop: true, verbose: true, filter: "^tank/")
      ZfsMgmt::ZfsMgr::Snapshot.start(["destroy", "--noop", "--verbose", "--filter", "^tank/"])
    end

    it "dispatches `snapshot create --noop` to ZfsMgmt.snapshot_create" do
      expect(ZfsMgmt).to receive(:snapshot_create).with(noop: true, filter: ".+")
      ZfsMgmt::ZfsMgr::Snapshot.start(["create", "--noop"])
    end
  end

  describe ".zfs_holds, .zfs_hold, and .zfs_release" do
    before do
      ZfsMgmt.global_options = {"zfs_binary" => "zfs"}
    end

    it "parses tab-separated hold names from zfs holds -H output" do
      allow(ZfsMgmt).to receive(:`).with("zfs holds -H tank/fs@s1")
        .and_return("tank/fs@s1\thold1\tWed Nov 18 12:00 2026\ntank/fs@s1\thold2\tWed Nov 18 12:01 2026\n")
      system("true")

      expect(ZfsMgmt.zfs_holds("tank/fs@s1")).to eq(["hold1", "hold2"])
    end

    it "invokes system_com with zfs hold and zfs release" do
      expect(ZfsMgmt).to receive(:system_com).with(["zfs", "hold", "mytag", "tank/fs@s1"]) { system("true") }
      ZfsMgmt.zfs_hold("mytag", "tank/fs@s1")

      expect(ZfsMgmt).to receive(:system_com).with(["zfs", "release", "mytag", "tank/fs@s1"]) { system("true") }
      ZfsMgmt.zfs_release("mytag", "tank/fs@s1")
    end

    it "supports recursive (-r) and SSH command_prefix on zfs_holds, zfs_hold, and zfs_release" do
      ssh_prefix = ["ssh", "-o", "BatchMode=yes", "drhost"]

      expect(ZfsMgmt).to receive(:`).with("ssh -o BatchMode=yes drhost 'zfs holds -H -r tank/fs@s1'")
        .and_return("tank/fs@s1\tzfsmgmt\tWed Nov 18 12:00 2026\ntank/fs/child@s1\tzfsmgmt\tWed Nov 18 12:00 2026\n")
      system("true")
      expect(ZfsMgmt.zfs_holds("tank/fs@s1", recursive: true, command_prefix: ssh_prefix)).to eq(["zfsmgmt"])

      expect(ZfsMgmt).to receive(:system_com).with([*ssh_prefix, "'zfs hold -r zfsmgmt tank/fs@s1'"]) { system("true") }
      ZfsMgmt.zfs_hold("zfsmgmt", "tank/fs@s1", recursive: true, command_prefix: ssh_prefix)

      expect(ZfsMgmt).to receive(:system_com).with([*ssh_prefix, "'zfs release -r zfsmgmt tank/fs@s1'"]) { system("true") }
      ZfsMgmt.zfs_release("zfsmgmt", "tank/fs@s1", recursive: true, command_prefix: ssh_prefix)
    end
  end

  describe "automatic snapshot hold precedence and lifecycle" do
    let(:zfs) { "tank/sub/fs" }
    let(:snaps) do
      {
        "tank/sub/fs@snap1" => {"creation" => 1000, "userrefs" => 0},
        "tank/sub/fs@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
    end

    around do |example|
      Dir.mktmpdir do |tmpdir|
        ZfsMgmt.global_options = {
          state_db: File.join(tmpdir, "send_state.pstore"),
          zfs_binary: "zfs",
          mbuffer_binary: "mbuffer"
        }
        ZfsMgmt.config = nil
        example.run
      ensure
        ZfsMgmt.config = nil
      end
    end

    before do
      allow(ZfsMgmt).to receive(:local_hostname).and_return("recvhost")
    end

    describe ".effective_hold_tag" do
      it "scopes hold tags by operation, host, and receiving dataset" do
        expect(ZfsMgmt.effective_hold_tag("zfsmgmt", operation: nil, state_destination: "zfs_recv@drhost:backup/tank/data", recv_dataset: "backup/tank/data"))
          .to eq("zfsmgmt:send:drhost:backup/tank/data")
        expect(ZfsMgmt.effective_hold_tag("zfsmgmt", operation: nil, state_destination: "backup/tank/data", recv_dataset: "backup/tank/data"))
          .to eq("zfsmgmt:send:local:backup/tank/data")
        expect(ZfsMgmt.effective_hold_tag("zfsmgmt", operation: "recv", state_destination: "backup/tank/data", recv_dataset: "backup/tank/data"))
          .to eq("zfsmgmt:recv:recvhost:backup/tank/data")
      end

      it "sanitizes unsafe characters and caps tags at MAX_HOLD_TAG_LENGTH with a SHA256 suffix" do
        sanitized = ZfsMgmt.effective_hold_tag("tag", operation: nil, state_destination: "host:pool/my data$1", recv_dataset: "pool/my data$1")
        expect(sanitized).to eq("tag:send:host:pool/my_data_1")

        long_ds = "pool/" + ("segment/" * 30) + "leaf"
        capped = ZfsMgmt.effective_hold_tag("zfsmgmt", operation: nil, state_destination: "drhost:#{long_ds}", recv_dataset: long_ds)
        expect(capped.bytesize).to eq(ZfsMgmt::MAX_HOLD_TAG_LENGTH)
        expect(capped).to start_with("zfsmgmt:send:drhost:")
        expect(capped).to match(/-[0-9a-f]{16}\z/)
      end
    end

    it "respects hold and hold_tag precedence across CLI, per-zfs config, top-level config, ZFS props, and defaults" do
      expect(ZfsMgmt.hold_enabled?({}, {})).to eq(false)
      expect(ZfsMgmt.resolve_hold_tag({}, {})).to eq("zfsmgmt")
      expect(ZfsMgmt.hold_enabled?({}, {"zfsmgmt:hold" => "on"})).to eq(true)
      expect(ZfsMgmt.resolve_hold_tag({}, {"zfsmgmt:hold_tag" => "prop_tag"})).to eq("prop_tag")

      ZfsMgmt.config = ZfsMgmt::Config.from_hash(
        "hold" => false,
        "hold_tag" => "top_tag",
        "zfs" => {
          "tank/enabled" => {"hold" => true, "hold_tag" => "ds_tag"},
          "tank/toponly" => {}
        }
      )

      top_only = ZfsMgmt.build_zfs_from_props("tank/toponly", {"zfsmgmt:hold" => "true", "zfsmgmt:hold_tag" => "prop_tag"})
      expect(ZfsMgmt.hold_enabled?({}, top_only)).to eq(false)
      expect(ZfsMgmt.resolve_hold_tag({}, top_only)).to eq("top_tag")

      ds_on = ZfsMgmt.build_zfs_from_props("tank/enabled", {"zfsmgmt:hold" => "false", "zfsmgmt:hold_tag" => "prop_tag"})
      expect(ZfsMgmt.hold_enabled?({}, ds_on)).to eq(true)
      expect(ZfsMgmt.resolve_hold_tag({}, ds_on)).to eq("ds_tag")

      cli_opts = Thor::CoreExt::HashWithIndifferentAccess.new(hold: false, hold_tag: "cli_tag")
      expect(ZfsMgmt.hold_enabled?(cli_opts, ds_on)).to eq(false)
      expect(ZfsMgmt.resolve_hold_tag(cli_opts, ds_on)).to eq("cli_tag")
    end

    it "places hold before initial send, holds received snapshot on success, and handles initial + incremental fallthrough" do
      props = {
        "zfsmgmt:destination" => "drhost:backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true",
        "zfsmgmt:hold_tag" => "rep_tag"
      }
      dest = "backup/dest/fs"
      tag = "rep_tag:send:drhost:backup/dest/fs"
      ssh = ["ssh", "-o", "BatchMode=yes", "drhost"]
      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: ssh)
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("missing"))

      # Initial send (snap1)
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: []).ordered
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "\"#{zfs}@snap1\"", "|",
        "mbuffer", "-q", "|",
        *ssh,
        "'mbuffer -q | zfs recv -s \"#{dest}\"'"
      ]).ordered.and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap1", recursive: false, command_prefix: ssh).ordered.and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{dest}@snap1", recursive: false, command_prefix: ssh).ordered

      # Incremental fallthrough (snap1 -> snap2)
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest, types: ["snapshot"], command_prefix: ssh, properties: ["creation", "userrefs"]
      ).ordered.and_return({
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 1}
      })
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap2", recursive: false, command_prefix: []).ordered
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', "\"#{zfs}@snap2\"", "|",
        "mbuffer", "-q", "|",
        *ssh,
        "'mbuffer -q | zfs recv -s \"#{dest}\"'"
      ]).ordered.and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap2", recursive: false, command_prefix: ssh).ordered.and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{dest}@snap2", recursive: false, command_prefix: ssh).ordered
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap1", recursive: false, command_prefix: []).ordered.and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: []).ordered
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap1", recursive: false, command_prefix: ssh).ordered.and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{dest}@snap1", recursive: false, command_prefix: ssh).ordered

      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "aborts transfer if placing initial send hold fails" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      dest = "backup/dest/fs"
      tag = "zfsmgmt:send:local:backup/dest/fs"
      single_snap = {"#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 0}}

      allow(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("missing"))

      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: [])
        .and_raise("hold failed")
      expect(ZfsMgmt.logger).to receive(:error).with(/unable to ensure hold #{Regexp.escape(tag)} on #{zfs}@snap1/)
      expect(ZfsMgmt).not_to receive(:system_com)
      ZfsMgmt.zfs_send({}, zfs, props, single_snap)
    end

    it "releases newly placed hold if initial send fails" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      dest = "backup/dest/fs"
      tag = "zfsmgmt:send:local:backup/dest/fs"
      single_snap = {"#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 0}}

      allow(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: [])
        .and_raise(ZfsMgmt::ZfsDatasetNotFoundError.new("missing"))

      status_fail = instance_double(Process::Status, success?: false, exitstatus: 1)
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: []).ordered
      expect(ZfsMgmt).to receive(:system_com).ordered.and_return(status_fail)
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: []).ordered
      ZfsMgmt.zfs_send({}, zfs, props, single_snap)
    end

    it "releases previous and stale holds matching current leg hold_tag on both sides while keeping unrelated and other-leg holds" do
      props = {
        "zfsmgmt:destination" => "drhost:backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      dest = "backup/dest/fs"
      tag = "zfsmgmt:send:drhost:backup/dest/fs"
      other_leg_tag = "zfsmgmt:send:otherhost:offsite/dest/fs"
      ssh = ["ssh", "-o", "BatchMode=yes", "drhost"]
      send_snaps_with_stale = {
        "#{zfs}@snap0" => {"creation" => 500, "userrefs" => 2}, # stale hold + unrelated hold
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 2}, # previous common snap + other leg hold
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}  # new snap
      }
      recv_snaps_with_stale = {
        "#{dest}@snap0" => {"creation" => 500, "userrefs" => 1}, # unrelated hold only
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 1}  # previous common snap
      }
      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)

      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: ssh).and_return({dest => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest, types: ["snapshot"], command_prefix: ssh, properties: ["creation", "userrefs"]
      ).and_return(recv_snaps_with_stale)

      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap2", recursive: false, command_prefix: []).ordered
      expect(ZfsMgmt).to receive(:system_com).ordered.and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap2", recursive: false, command_prefix: ssh).ordered.and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{dest}@snap2", recursive: false, command_prefix: ssh).ordered

      # Stale release on sending side
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap0", recursive: false, command_prefix: []).and_return([tag, "keep_manual"])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{zfs}@snap0", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap1", recursive: false, command_prefix: []).and_return([tag, other_leg_tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: [])
      expect(ZfsMgmt).not_to receive(:zfs_release).with(other_leg_tag, anything, anything)

      # Stale release on receiving side (snap0 lacks tag so not released)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap0", recursive: false, command_prefix: ssh).and_return(["keep_manual"])
      expect(ZfsMgmt).not_to receive(:zfs_release).with(tag, "#{dest}@snap0", anything)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap1", recursive: false, command_prefix: ssh).and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{dest}@snap1", recursive: false, command_prefix: ssh)

      ZfsMgmt.zfs_send({}, zfs, props, send_snaps_with_stale)
    end

    it "uses -r on holds when replicating and isolates relay recv holds from downstream send holds" do
      props = {
        "zfsmgmt:source" => "srchost:tank/sub/fs",
        "zfsmgmt:source@source" => "local",
        "zfsmgmt:send_replicate" => "true",
        "zfsmgmt:send_replicate@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      local_ds = "backup/sub/fs"
      src_path = "tank/sub/fs"
      recv_tag = "zfsmgmt:recv:recvhost:backup/sub/fs"
      downstream_send_tag = "zfsmgmt:send:hostc:offsite/sub/fs"
      ssh = ["ssh", "-o", "BatchMode=yes", "srchost"]
      src_snaps = {
        "#{src_path}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{src_path}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)

      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: src_path, types: ["snapshot"], command_prefix: ssh, properties: ["creation", "userrefs"]
      ).and_return(src_snaps)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: local_ds, command_prefix: []).and_return({local_ds => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: local_ds, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({
        "#{local_ds}@snap1" => {"creation" => 1000, "userrefs" => 2}
      })

      expect(ZfsMgmt).to receive(:zfs_hold).with(recv_tag, "#{src_path}@snap2", recursive: true, command_prefix: ssh).ordered
      expect(ZfsMgmt).to receive(:system_com).ordered.and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{local_ds}@snap2", recursive: true, command_prefix: []).ordered.and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(recv_tag, "#{local_ds}@snap2", recursive: true, command_prefix: []).ordered

      expect(ZfsMgmt).to receive(:zfs_holds).with("#{src_path}@snap1", recursive: true, command_prefix: ssh).and_return([recv_tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(recv_tag, "#{src_path}@snap1", recursive: true, command_prefix: ssh)
      # Relay downstream send hold on local_ds@snap1 is preserved
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{local_ds}@snap1", recursive: true, command_prefix: []).and_return([recv_tag, downstream_send_tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(recv_tag, "#{local_ds}@snap1", recursive: true, command_prefix: [])
      expect(ZfsMgmt).not_to receive(:zfs_release).with(downstream_send_tag, anything, anything)

      ZfsMgmt.zfs_recv({}, local_ds, props)
    end

    it "keeps other destinations' holds across multi-destination sends on success and failure" do
      dest1 = "backup1/fs"
      dest2 = "backup2/fs"
      tag1 = "zfsmgmt:send:local:backup1/fs"
      tag2 = "zfsmgmt:send:local:backup2/fs"
      props = {
        "zfsmgmt:destination" => "backup1,backup2",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      multi_snaps = {
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 2},
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      status_fail = instance_double(Process::Status, success?: false, exitstatus: 1)

      # Dest 1 succeeds: holds snap2 with tag1, releases ONLY tag1 on snap1 (leaving tag2 intact)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest1, command_prefix: []).and_return({dest1 => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest1, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{dest1}@snap1" => {"creation" => 1000, "userrefs" => 1}})
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag1, "#{zfs}@snap2", recursive: false, command_prefix: []).once
      expect(ZfsMgmt).to receive(:system_com).with(array_including('"backup1/fs"')).and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest1}@snap2", recursive: false, command_prefix: []).and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag1, "#{dest1}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap1", recursive: false, command_prefix: []).and_return([tag1, tag2])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag1, "#{zfs}@snap1", recursive: false, command_prefix: [])
      expect(ZfsMgmt).not_to receive(:zfs_release).with(tag2, "#{zfs}@snap1", anything)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest1}@snap1", recursive: false, command_prefix: []).and_return([tag1])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag1, "#{dest1}@snap1", recursive: false, command_prefix: [])

      # Dest 2 sees snap2 held with tag1, adds tag2, fails transfer, and releases ONLY tag2 (leaving tag1 on snap2)
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: dest2, command_prefix: []).and_return({dest2 => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest2, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{dest2}@snap1" => {"creation" => 1000, "userrefs" => 1}})
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap2", recursive: false, command_prefix: []).and_return([tag1])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag2, "#{zfs}@snap2", recursive: false, command_prefix: []).once
      expect(ZfsMgmt).to receive(:system_com).with(array_including('"backup2/fs"')).and_return(status_fail)
      expect(ZfsMgmt).to receive(:zfs_release).with(tag2, "#{zfs}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).not_to receive(:zfs_release).with(tag1, "#{zfs}@snap2", anything)

      ZfsMgmt.zfs_send({}, zfs, props, multi_snaps)
    end

    it "logs an error and skips zfs_send when both hold and send_holds are enabled" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true",
        "zfsmgmt:send_holds" => "true"
      }
      expect(ZfsMgmt.logger).to receive(:error).with("#{zfs}: hold and send_holds cannot both be enabled, skipping")
      expect(ZfsMgmt).not_to receive(:zfsget)
      expect(ZfsMgmt).not_to receive(:zfs_hold)
      expect(ZfsMgmt).not_to receive(:system_com)
      ZfsMgmt.zfs_send({}, zfs, props, snaps)
    end

    it "logs an error and skips zfs_recv when CLI --hold conflicts with property send_holds" do
      recv_props = {
        "zfsmgmt:source" => "tank/sub/fs",
        "zfsmgmt:source@source" => "local",
        "zfsmgmt:send_holds" => "true"
      }
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: "tank/sub/fs", types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return(snaps)
      expect(ZfsMgmt.logger).to receive(:error).with("tank/sub/fs: hold and send_holds cannot both be enabled, skipping")
      expect(ZfsMgmt).not_to receive(:zfs_hold)
      expect(ZfsMgmt).not_to receive(:system_com)
      ZfsMgmt.zfs_recv(Thor::CoreExt::HashWithIndifferentAccess.new(hold: true), "backup/sub/fs", recv_props)
    end

    it "proceeds when CLI --no-holds or --no-hold resolves a property conflict" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true",
        "zfsmgmt:send_holds" => "true"
      }
      dest = "backup/dest/fs"
      tag = "zfsmgmt:send:local:backup/dest/fs"
      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)

      allow(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: []).and_return({dest => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"#{dest}@snap1" => {"creation" => 1000, "userrefs" => 1}})

      # --no-holds disables send_holds so hold lifecycle runs
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-i", '"@snap1"', "\"#{zfs}@snap2\"", "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{dest}\""
      ]).and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap2", recursive: false, command_prefix: []).and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{dest}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap1", recursive: false, command_prefix: []).and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap1", recursive: false, command_prefix: []).and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{dest}@snap1", recursive: false, command_prefix: [])

      ZfsMgmt.zfs_send(Thor::CoreExt::HashWithIndifferentAccess.new(holds: false), zfs, props, {
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })

      # --no-hold disables hold so zfs send -h runs without managing holds
      expect(ZfsMgmt).not_to receive(:zfs_hold)
      expect(ZfsMgmt).to receive(:system_com).with([
        "zfs", "send", "-h", "-i", '"@snap1"', "\"#{zfs}@snap2\"", "|",
        "mbuffer", "-q", "|",
        "zfs", "recv", "-s", "\"#{dest}\""
      ]).and_return(status_ok)

      ZfsMgmt.zfs_send(Thor::CoreExt::HashWithIndifferentAccess.new(hold: false), zfs, props, {
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 0},
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}
      })
    end

    it "does not release previous holds if placing receiving snapshot hold fails after transfer" do
      status_ok = instance_double(Process::Status, success?: true, exitstatus: 0)
      tag = "zfsmgmt:send:local:backup3/fs"
      single_props = {
        "zfsmgmt:destination" => "backup3",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      single_snaps = {
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
      expect(ZfsMgmt).to receive(:zfsget).with(zfs: "backup3/fs", command_prefix: []).and_return({"backup3/fs" => {}})
      expect(ZfsMgmt).to receive(:zfsget).with(
        zfs: "backup3/fs", types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return({"backup3/fs@snap1" => {"creation" => 1000, "userrefs" => 1}})
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:system_com).and_return(status_ok)
      expect(ZfsMgmt).to receive(:zfs_holds).with("backup3/fs@snap2", recursive: false, command_prefix: []).and_return([])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "backup3/fs@snap2", recursive: false, command_prefix: []).and_raise("recv hold failed")
      expect(ZfsMgmt.logger).to receive(:error).with(/unable to ensure hold #{Regexp.escape(tag)} on backup3\/fs@snap2/)
      expect(ZfsMgmt).not_to receive(:zfs_release)

      ZfsMgmt.zfs_send({}, zfs, single_props, single_snaps)
    end

    it "skips all hold commands during --noop" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      dest = "backup/dest/fs"
      synced_send_snaps = {
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
      synced_recv_snaps = {
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{dest}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }

      allow(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: []).and_return({dest => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return(synced_recv_snaps)

      expect(ZfsMgmt).not_to receive(:zfs_holds)
      expect(ZfsMgmt).not_to receive(:zfs_hold)
      expect(ZfsMgmt).not_to receive(:zfs_release)
      ZfsMgmt.zfs_send(Thor::CoreExt::HashWithIndifferentAccess.new(noop: true), zfs, props, synced_send_snaps)
    end

    it "reconciles holds and cleans up stale holds when already in sync without stripping foreign leg holds" do
      props = {
        "zfsmgmt:destination" => "backup/dest",
        "zfsmgmt:destination@source" => "local",
        "zfsmgmt:hold" => "true"
      }
      dest = "backup/dest/fs"
      tag = "zfsmgmt:send:local:backup/dest/fs"
      foreign_leg = "zfsmgmt:send:hostc:offsite/dest/fs"
      synced_send_snaps = {
        "#{zfs}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{zfs}@snap2" => {"creation" => 2000, "userrefs" => 0}
      }
      synced_recv_snaps = {
        "#{dest}@snap1" => {"creation" => 1000, "userrefs" => 1},
        "#{dest}@snap2" => {"creation" => 2000, "userrefs" => 1}
      }

      allow(ZfsMgmt).to receive(:zfsget).with(zfs: dest, command_prefix: []).and_return({dest => {}})
      allow(ZfsMgmt).to receive(:zfsget).with(
        zfs: dest, types: ["snapshot"], command_prefix: [], properties: ["creation", "userrefs"]
      ).and_return(synced_recv_snaps)

      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{zfs}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap2", recursive: false, command_prefix: []).and_return([foreign_leg])
      expect(ZfsMgmt).to receive(:zfs_hold).with(tag, "#{dest}@snap2", recursive: false, command_prefix: [])
      expect(ZfsMgmt).not_to receive(:zfs_release).with(foreign_leg, anything, anything)
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{zfs}@snap1", recursive: false, command_prefix: []).and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{zfs}@snap1", recursive: false, command_prefix: [])
      expect(ZfsMgmt).to receive(:zfs_holds).with("#{dest}@snap1", recursive: false, command_prefix: []).and_return([tag])
      expect(ZfsMgmt).to receive(:zfs_release).with(tag, "#{dest}@snap1", recursive: false, command_prefix: [])
      ZfsMgmt.zfs_send({}, zfs, props, synced_send_snaps)
    end
  end

  describe "ZfsMgmt::Restic.restic_snapshots" do
    it "parses restic snapshots JSON output and indexes snapshots by zfsmgmt:snapshot tag" do
      json_out = JSON.generate([
        {
          "id" => "abc12345",
          "time" => "2026-11-17T12:00:00Z",
          "tags" => [
            "zfsmgmt",
            "zfsmgmt:zfs=tank/fs",
            "zfsmgmt:snapshot=tank/fs@s1",
            "zfsmgmt:level=0"
          ]
        }
      ])

      opts = Thor::CoreExt::HashWithIndifferentAccess.new(
        restic_binary: "restic",
        password_file: "/etc/restic.pw",
        repo: "/srv/restic"
      )

      expect(ZfsMgmt::Restic).to receive(:`)
        .with("restic snapshots --json --tag zfsmgmt --path /tank/fs -p /etc/restic.pw --repo /srv/restic")
        .and_return(json_out)
      system("true")

      snaps, index = ZfsMgmt::Restic.restic_snapshots("tank/fs", opts, {})
      expect(snaps.length).to eq(1)
      expect(snaps.first["zfsmgmt:level"]).to eq(0)
      expect(snaps.first["zfsmgmt:zfs"]).to eq("tank/fs")
      expect(index["tank/fs@s1"]).to eq(snaps.first)
    end
  end

  def capture_stdout
    old_stdout = $stdout
    $stdout = StringIO.new
    yield
    $stdout.string
  ensure
    $stdout = old_stdout
  end
end
