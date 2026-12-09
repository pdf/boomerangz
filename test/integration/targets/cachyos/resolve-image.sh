#!/usr/bin/env bash
# Resolves the base image for the CachyOS target: the newest Arch Linux cloud
# image on the mirror, accepted only with a valid arch-boxes signature over
# its checksum file. Prints the image's file name, URL and sha256, one per
# line, for the host harness to download and check.
#
# Arch prunes its cloud images after about three months, so a pinned build
# stops downloading. Pinning bought no reproducibility either: provisioning
# runs `pacman -Syu` against the live repositories, so the guest is current
# whichever image it starts from.
#
# The trust anchor is the arch-boxes primary key fingerprint below. The key
# itself is fetched from the arch-boxes README over HTTPS, the only place it
# is published, so a subkey that is extended or replaced under the same
# primary keeps verifying without a change here. Only the key with that
# fingerprint is ever used to verify.
#
# The environment overrides exist so the host-safe test can serve its own
# index, key and signatures; nothing else sets them.

set -euo pipefail

readonly index=${BOOMERANGZ_ARCH_IMAGE_INDEX:-https://geo.mirror.pkgbuild.com/images}
readonly key_source=${BOOMERANGZ_ARCH_KEY_SOURCE:-https://gitlab.archlinux.org/archlinux/arch-boxes/-/raw/master/README.md}
readonly key_fingerprint=${BOOMERANGZ_ARCH_KEY_FINGERPRINT:-1B9A16984A4E8CB448712D2AE0B78BF4326C6F8F}

fail() {
	printf 'resolve-image.sh: %s\n' "$*" >&2
	exit 1
}

fetch() {
	curl --fail --location --silent --show-error "$@"
}

work=$(mktemp -d)
readonly work
trap 'rm -rf -- "$work"' EXIT

listing=$(fetch "$index/latest/") || fail "could not list $index/latest/"
# A listing carries each name in several links (the image, its checksum, its
# signatures); exactly one dated image must remain once they are folded.
names=$(grep -oE 'href="Arch-Linux-x86_64-cloudimg-[0-9]{8}\.[0-9]+\.qcow2"' <<<"$listing" | sort -u) ||
	fail "no dated cloud image in $index/latest/"
[[ $names =~ ^href=\"(Arch-Linux-x86_64-cloudimg-([0-9]{8}\.[0-9]+)\.qcow2)\"$ ]] ||
	fail "expected one dated cloud image in $index/latest/, found: ${names//$'\n'/ }"
readonly name=${BASH_REMATCH[1]}
readonly url=$index/v${BASH_REMATCH[2]}/$name

fetch "$url.SHA256" --output "$work/checksum" || fail "could not download $url.SHA256"
fetch "$url.SHA256.sig" --output "$work/checksum.sig" || fail "could not download $url.SHA256.sig"

key_page=$(fetch "$key_source") || fail "could not download $key_source"
key_block=$(sed -n '/-----BEGIN PGP PUBLIC KEY BLOCK-----/,/-----END PGP PUBLIC KEY BLOCK-----/p' <<<"$key_page")
[[ -n $key_block ]] || fail "no public key block in $key_source"
export GNUPGHOME=$work/gnupg
mkdir -m 0700 -- "$GNUPGHOME"
gpg --batch --quiet --import <<<"$key_block" 2>/dev/null || fail "could not import the key from $key_source"
# Export by fingerprint so the keyring holds that key and nothing else the
# page might carry; an empty export means the pinned key was not there.
gpg --batch --export "$key_fingerprint" >"$work/keyring.gpg" 2>/dev/null
[[ -s $work/keyring.gpg ]] || fail "$key_source does not carry key $key_fingerprint"
gpgv --keyring "$work/keyring.gpg" "$work/checksum.sig" "$work/checksum" 2>"$work/gpgv.log" || {
	cat -- "$work/gpgv.log" >&2
	fail "bad signature on $url.SHA256"
}

[[ $(wc -l <"$work/checksum") -eq 1 ]] || fail "expected one line in $url.SHA256"
read -r sha256 listed_name extra <"$work/checksum"
[[ $sha256 =~ ^[0-9a-f]{64}$ && $listed_name == "$name" && -z ${extra:-} ]] ||
	fail "unexpected checksum line in $url.SHA256"

printf '%s\n' "$name" "$url" "$sha256"
