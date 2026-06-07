#!/bin/bash

# When you change this file, you must take manual action. Read this doc:
# - https://docs.sandstorm.io/en/latest/vagrant-spk/customizing/#setupsh

set -euo pipefail
# This is the ideal place to do things like:
#
#    export DEBIAN_FRONTEND=noninteractive
#    apt-get update
#    apt-get install -y nginx nodejs nodejs-legacy python2.7 mysql-server
#
# If the packages you're installing here need some configuration adjustments,
# this is also a good place to do that:
#
#    sed --in-place='' \
#            --expression 's/^user www-data/#user www-data/' \
#            --expression 's#^pid /run/nginx.pid#pid /var/run/nginx.pid#' \
#            --expression 's/^\s*error_log.*/error_log stderr;/' \
#            --expression 's/^\s*access_log.*/access_log off;/' \
#            /etc/nginx/nginx.conf

export DEBIAN_FRONTEND=noninteractive

apt-get update
apt-get install -qq build-essential pkg-config capnproto ca-certificates curl

export RUSTUP_HOME=/opt/rust/rustup
export CARGO_HOME=/opt/rust/cargo

if [[ ! -x /opt/rust/cargo/bin/rustup ]]; then
  mkdir -p /opt/rust
  curl https://sh.rustup.rs -sSf | sh -s -- -y --profile minimal --default-toolchain stable --no-modify-path
else
  /opt/rust/cargo/bin/rustup toolchain install stable
  /opt/rust/cargo/bin/rustup default stable
fi

chmod -R a+rX /opt/rust

cat >/usr/local/bin/cargo <<'EOF'
#!/bin/sh
export RUSTUP_HOME=/opt/rust/rustup
exec /opt/rust/cargo/bin/cargo "$@"
EOF

cat >/usr/local/bin/rustc <<'EOF'
#!/bin/sh
export RUSTUP_HOME=/opt/rust/rustup
exec /opt/rust/cargo/bin/rustc "$@"
EOF

cat >/usr/local/bin/rustup <<'EOF'
#!/bin/sh
export RUSTUP_HOME=/opt/rust/rustup
export CARGO_HOME=/opt/rust/cargo
exec /opt/rust/cargo/bin/rustup "$@"
EOF

chmod 0755 /usr/local/bin/cargo /usr/local/bin/rustc /usr/local/bin/rustup

exit 0
