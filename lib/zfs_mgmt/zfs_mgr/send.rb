# zfs send stuff

class ZfsMgmt::ZfsMgr::Send < Thor
  extend ZfsMgmt::ZfsMgr::TransferOptions

  class_option :filter, :type => :string, :default => '.+',
               :desc => 'only act on zfs matching this regexp'
  desc "all", "send all zfs configured via user properties"
  method_option :remote, :type => :string,
                :desc => 'DEPRECATED: remote specification like root@otherhost or localhost (specify in destination property or config instead)'
  define_transfer_options
  def all()
    ZfsMgmt.set_log_level(options[:loglevel])
    ZfsMgmt.global_options = options
    ZfsMgmt.load_config
    lock = ZfsMgmt.lock(options)

    ZfsMgmt.zfs_send_all(options)
    ZfsMgmt.unlock(lock)
  end
end
