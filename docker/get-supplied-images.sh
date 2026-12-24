#!/usr/bin/env bash

# Gets the supplied Docker images (the Dashboard UI, beta) ready for docker compose.
# Nothing is built.
#
# Usage:
#   docker/get-supplied-images.sh file [ARCHIVE]      # extract them from the supplied archive
#   docker/get-supplied-images.sh url [URL]           # download the archive, then as "file"
#   docker/get-supplied-images.sh registry [REF...]   # pull them from a registry
#
#   file:     ARCHIVE defaults to supplied-images.tar next to this script.
#   url:      URL defaults to $SUPPLIED_IMAGES_URL, else DEFAULT_URL below.
#   registry: REF defaults to $SUPPLIED_IMAGES_REFS (space-separated), else DEFAULT_REFS below.
#
# The archive holds one image file per CPU type, plus IMAGES (the manifest) and SHA256SUMS.
# Only the files for this machine's CPU (amd64 or arm64) are extracted and checked, then
# loaded. Each image ends up locally as <name>:<version> and <name>:latest, which is what
# the compose file uses (pull_policy: never).
# Works with the bash 3.2 that macOS ships. Needs Docker running; "url" needs curl or wget.
set -euo pipefail

# ---- course settings (edit when publishing) ----
DEFAULT_URL=""     # a direct download link, if there is one (else: the course website, by hand)
DEFAULT_REFS=""    # registry images, space-separated, if published
GET="download the supplied-images file from the course website, save it as docker/supplied-images.tar, then run: docker/get-supplied-images.sh file"

here=$(cd "$(dirname "$0")" && pwd)
tmp=""; trap '[ -z "$tmp" ] || rm -rf "$tmp"' EXIT
die() { echo "get-supplied-images: $*" >&2; exit 1; }
usage() { sed -n '/^# Usage:/,/^#   registry:/p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

method=${1:-}; [ $# -gt 0 ] && shift
case "$method" in file|url|registry) ;; *) usage ;; esac

docker info >/dev/null 2>&1 || die "Docker is not running (start Docker Desktop or the docker service)."
arch=$(docker version --format '{{.Server.Arch}}' 2>/dev/null || uname -m)
case "$arch" in
  x86_64|amd64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) die "unsupported CPU type: $arch (the images exist for amd64 and arm64)" ;;
esac

sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }

tag_local() { # REF NAME VERSION
  if [ "$1" != "$2:$3" ]; then docker tag "$1" "$2:$3"; fi
  docker tag "$1" "$2:latest"
  echo "Ready: $2:$3 ($arch)"
}

from_archive() {
  local archive=$1 name version platform file want ref n=0
  [ -f "$archive" ] || die "no such file: $archive ($GET)"
  tmp=$(mktemp -d)
  tar -xf "$archive" -C "$tmp" IMAGES SHA256SUMS 2>/dev/null || die "$archive is not a supplied-images archive (no IMAGES inside)"
  while read -r name version platform file; do
    case "$name" in ''|'#'*) continue ;; esac
    [ "$platform" = "linux/$arch" ] || continue
    echo "Extracting $file ..."
    tar -xf "$archive" -C "$tmp" "$file" 2>/dev/null || tar -xf "$archive" -C "$tmp" "./$file" || die "$file is missing from $archive"
    want=$(grep " \*\{0,1\}\(\./\)\{0,1\}$file\$" "$tmp/SHA256SUMS" | cut -d' ' -f1 || true)
    [ -z "$want" ] || [ "$(sha256 "$tmp/$file")" = "$want" ] || die "checksum mismatch for $file (corrupt or partial archive?)"
    echo "Loading $name:$version ..."
    ref=$(docker load -i "$tmp/$file" | sed -n 's/^Loaded image: //p' | tail -n1)
    [ -n "$ref" ] || die "docker load did not name an image for $file"
    tag_local "$ref" "$name" "$version"
    rm -f "$tmp/$file"
    n=$((n + 1))
  done < "$tmp/IMAGES"
  [ "$n" -gt 0 ] || die "$archive has no images for linux/$arch"
  echo "Done: $n image(s). Start the cluster with docker compose as usual."
}

download() {
  if command -v curl >/dev/null; then curl -fL --retry 3 -o "$2" "$1"
  elif command -v wget >/dev/null; then wget -O "$2" "$1"
  else die "need curl or wget to download"; fi
}

case "$method" in
  file)
    from_archive "${1:-$here/supplied-images.tar}"
    ;;
  url)
    url=${1:-${SUPPLIED_IMAGES_URL:-$DEFAULT_URL}}
    [ -n "$url" ] || die "no download URL is set: pass one, or $GET"
    dest="$here/supplied-images.tar"
    echo "Downloading $url ..."
    download "$url" "$dest.part" || { rm -f "$dest.part"; die "download failed: $url"; }
    mv "$dest.part" "$dest"
    from_archive "$dest"
    ;;
  registry)
    refs=${*:-${SUPPLIED_IMAGES_REFS:-$DEFAULT_REFS}}
    [ -n "$refs" ] || die "no registry images are set: pass them, or $GET"
    for ref in $refs; do
      last=${ref##*/}                                  # smr-dashboard:0.1.0
      name=${last%%[:@]*}; version=${last#*:}
      [ "$version" != "$last" ] || version=latest
      echo "Pulling $ref ($arch) ..."
      docker pull --platform "linux/$arch" "$ref" || die "docker pull failed: $ref"
      tag_local "$ref" "$name" "$version"
    done
    ;;
esac
