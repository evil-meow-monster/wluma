#!/usr/bin/env bash

echo 'note to myself! if it fails to build due to build.rs: use and set env variable WLUMA_VERSION'

cd "$(dirname "$(realpath "$0")")" || exit 1

_option_1() {
    true
    # This doesn’t work reliably all the time, probably due to a lack of root permissions and systemd (usual suspect) and some udev shenanigans.
    cargo install --path . || exit 1

    cat > "$XDG_CONFIG_HOME/systemd/user/wluma.service" <<'EOF'
[Unit]
Description=Adjusting screen brightness based on screen contents and amount of ambient light
PartOf=graphical-session.target
After=graphical-session.target

[Service]
ExecStart=%h/.local/share/cargo/bin/wluma
Restart=always
PrivateNetwork=true

[Install]
WantedBy=graphical-session.target
EOF

}

_option_2() {
    cargo build --release || exit 1
    set -x
    sudo cp ./target/release/wluma /usr/bin/
    set +x
    cp ./wluma.service "$XDG_CONFIG_HOME/systemd/user/wluma.service" 
}

_option_2

systemctl disable --now --user wluma
sleep 1
systemctl enable --now --user wluma

