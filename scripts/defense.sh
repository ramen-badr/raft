#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."
BIN="bin/node"
case "$(uname -s)" in
MINGW* | MSYS* | CYGWIN*) EXE=.exe ;;
*) EXE= ;;
esac
BIN="bin/node$EXE"
SELF=10.185.42.170
OTHER=10.185.42.104
CLIENT="8001=$SELF:8001,8002=$SELF:8002,8003=$SELF:8003"

win() {
  local title=$1 cmd=$2
  case "$(uname -s)" in
  Darwin)
    cmd=${cmd//\\/\\\\}
    cmd=${cmd//\"/\\\"}
    osascript >/dev/null <<EOF
tell application "Terminal"
  set t to do script "$cmd"
  set custom title of t to "$title"
  activate
end tell
EOF
    ;;
  Linux)
    if command -v gnome-terminal >/dev/null; then
      gnome-terminal -- bash -c "$cmd; exec bash"
    elif command -v konsole >/dev/null; then
      konsole -e bash -c "$cmd; exec bash" &
    elif command -v xfce4-terminal >/dev/null; then
      xfce4-terminal --command="bash -c \"$cmd; exec bash\"" &
    elif command -v xterm >/dev/null; then
      xterm -e bash -c "$cmd; exec bash" &
    else
      echo "не найден эмулятор терминала: gnome-terminal, konsole, xfce4-terminal или xterm" >&2
      exit 1
    fi
    ;;
  MINGW* | MSYS* | CYGWIN*)
    command -v wt >/dev/null || { echo "нужен Windows Terminal (wt)" >&2; exit 1; }
    wt new-tab --title "$title" bash -c "$cmd; exec bash"
    ;;
  *)
    echo "неизвестная ОС: $(uname -s)" >&2
    exit 1
    ;;
  esac
}

go build -o "$BIN" ./cmd/node

launch() {
  local id=$1 port=$2 peers=$3
  win "raft: узел $id" "$(printf 'cd %q && exec %q -id %d -http %s:%d -peers %s -client %s' \
    "$PWD" "$BIN" "$id" "$SELF" "$port" "$peers" "$CLIENT")"
}

launch 8001 8001 "8001=$SELF:8001,8002=$OTHER:22212,8003=$OTHER:22213"
launch 8002 8002 "8001=$OTHER:22221,8002=$SELF:8002,8003=$OTHER:22223"
launch 8003 8003 "8001=$OTHER:22231,8002=$OTHER:22232,8003=$SELF:8003"

sleep 3
for port in 8001 8002 8003; do curl -s --max-time 1 "http://$SELF:$port/status"; echo; done
