# send/recv state database management

class ZfsMgmt::ZfsMgr::State < Thor
  class_option :filter, :type => :string, :default => '.+',
               :desc => 'only act on zfs matching this regexp'
  default_command :show

  desc "show", "print a table of the values in the state db"
  method_option :check, :type => :boolean, :default => false,
                :desc => 'print a check_mk local style check output, one line for each entry in the db'
  def show()
    ZfsMgmt.set_log_level(options[:loglevel])
    ZfsMgmt.global_options = options
    ZfsMgmt.send_state_show(check: options[:check], filter: options[:filter])
  end

  desc "delete SOURCE [DESTINATION]", "delete a key (or all entries for a source) from the state db"
  def delete(zfs, destination = nil)
    ZfsMgmt.set_log_level(options[:loglevel])
    ZfsMgmt.global_options = options
    if destination
      ZfsMgmt.send_state_delete(zfs, destination)
    else
      ZfsMgmt.send_state_delete(zfs)
    end
  end

  desc "wipe", "remove all keys in state db"
  def wipe()
    ZfsMgmt.set_log_level(options[:loglevel])
    ZfsMgmt.global_options = options
    ZfsMgmt.send_state_wipe
  end
end
