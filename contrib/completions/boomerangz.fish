complete -c boomerangz -f
complete -c boomerangz -n '__fish_use_subcommand' -a 'config daemon dataset identity migrate pairing status trigger version'

function __boomerangz_needs_subcommand
    set -l group $argv[1]
    set -e argv[1]
    __fish_seen_subcommand_from $group; and not __fish_seen_subcommand_from $argv
end

function __boomerangz_list_datasets
    command -q zfs; or return
    command zfs list -H -o name -s name -t filesystem,volume 2>/dev/null
end

complete -c boomerangz -n '__boomerangz_needs_subcommand config check reload show' -a 'check reload show'
complete -c boomerangz -n '__boomerangz_needs_subcommand dataset abort-receive adopt clean inspect list reseed' -a 'abort-receive adopt clean inspect list reseed'
complete -c boomerangz -n '__boomerangz_needs_subcommand identity recover' -a 'recover'
complete -c boomerangz -n '__boomerangz_needs_subcommand pairing create import list revoke' -a 'create import list revoke'
complete -c boomerangz -n '__fish_seen_subcommand_from trigger migrate inspect adopt clean reseed abort-receive' -a '(__boomerangz_list_datasets)' -d 'ZFS dataset'
complete -c boomerangz -l config -r -F
complete -c boomerangz -l config-dir -r -F
complete -c boomerangz -l socket -r -F
complete -c boomerangz -l apply
complete -c boomerangz -l recursive
complete -c boomerangz -l all
complete -c boomerangz -l destroy-owned-snapshots
complete -c boomerangz -l forget-target -r
complete -c boomerangz -s w -l watch
complete -c boomerangz -l credential -r
complete -c boomerangz -l listener -r
complete -c boomerangz -l client-cert -r -F
complete -c boomerangz -l client-key -r -F
complete -c boomerangz -l scope -r -a 'status trigger replicate admin'
complete -c boomerangz -l expires-in -r
complete -c boomerangz -l owner -r
complete -c boomerangz -n '__fish_seen_subcommand_from pairing; and __fish_seen_subcommand_from import' -l replace -d 'Replace an existing credential of the same name'
complete -c boomerangz -n '__fish_seen_subcommand_from dataset; and __fish_seen_subcommand_from list' -l status -r -a 'all active member excluded target inactive invalid' -d 'Show only this status'
complete -c boomerangz -n '__fish_seen_subcommand_from status; and not __fish_seen_subcommand_from dataset pairing' -l status -r -a 'all active member excluded target inactive invalid' -d 'List only datasets with this status'
complete -c boomerangz -n '__fish_seen_subcommand_from status version migrate; or begin; __fish_seen_subcommand_from dataset; and __fish_seen_subcommand_from list inspect adopt clean reseed abort-receive; end; or begin; __fish_seen_subcommand_from identity; and __fish_seen_subcommand_from recover; end' -l json -d 'Emit JSON'
