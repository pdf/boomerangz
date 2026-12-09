#!/usr/bin/env bash

# Target adapter consumed by the generic QEMU host harness.
# shellcheck disable=SC2034
# The base image is the newest signed Arch cloud image; see resolve-image.sh.
target_image_glob='Arch-Linux-x86_64-cloudimg-*.qcow2'
target_image_format=qcow2
target_system_size=16G
target_guest_user=boomerangz-test
target_source_device=/dev/vdb
target_destination_device=/dev/vdc
target_system_device=virtio-blk-pci
target_data_device=virtio-blk-pci
target_network_device=virtio-net-pci
target_memory_mib=4096
target_vcpus=2
target_qemu_binary=qemu-system-x86_64
target_machine=q35,accel=kvm
target_cpu=host
target_seed_format=raw
target_poweroff_command='sudo poweroff'
target_provision_command="sudo /home/$target_guest_user/integration/target/provision.sh"
