#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."
BASE_PORT=${BASE_PORT:-8001}
ADDR=${ADDR:-10.185.42.170}
BATCH=${BATCH:-64}
DATA_DIR=".cluster"
case "$(uname -s)" in
MINGW* | MSYS* | CYGWIN*) EXE=.exe ;;
*) EXE= ;;
esac
BIN="bin/node$EXE"

mkdir -p "$DATA_DIR"

peers() {
  local n=$1 out=""
  for ((i = 0; i < n; i++)); do
    out+="${i}=${ADDR}:$((BASE_PORT + i)),"
  done
  echo "${out%,}"
}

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
    command -v mintty >/dev/null || { echo "нужен mintty (Git Bash)" >&2; exit 1; }
    mintty --title "$title" bash -c "$cmd; exec bash" &
    ;;
  *)
    echo "неизвестная ОС: $(uname -s)" >&2
    exit 1
    ;;
  esac
}

launch() {
  local id=$1 n=$2 inner cmd
  [[ "$BATCH" =~ ^[1-9][0-9]*$ ]] || { echo "BATCH должен быть целым числом от 1, получено '$BATCH'"; exit 1; }

  inner=$(printf 'echo $$ > %q; exec %q -id %d -batch %d -http %q -peers %q' \
    "$DATA_DIR/node$id.pid" "$BIN" "$id" "$BATCH" "$ADDR:$((BASE_PORT + id))" "$(peers "$n")")
  cmd=$(printf 'cd %q && sh -c %q' "$PWD" "$inner")
  win "raft: узел $id" "$cmd"
}

stop_node() {
  local id=$1 pid
  pid=$(cat "$DATA_DIR/node$id.pid" 2>/dev/null || true)
  rm -f "$DATA_DIR/node$id.pid"
  [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || return 1
}

cmd_start() {
  local n=${1:-3}
  local cluster=${2:-$n}
  command -v go >/dev/null || { echo "нужен Go в PATH"; exit 1; }
  go build -o "$BIN" ./cmd/node

  echo "$cluster" >"$DATA_DIR/size"
  for ((i = 0; i < n; i++)); do
    launch "$i" "$cluster"
  done

  echo "Запущено узлов: $n (id 0..$((n - 1))), кластер из $cluster, адрес $ADDR, порты $BASE_PORT..$((BASE_PORT + cluster - 1)), каждый в своем окне терминала"
  sleep 2
  "$0" status || true
}

cmd_stop() {
  local f id
  for f in "$DATA_DIR"/node*.pid; do
    [[ -f "$f" ]] || continue
    id=${f##*/node}
    stop_node "${id%.pid}" || true
  done
  echo "Кластер остановлен"
}

cmd_status() {
  for ((i = 0; i < 64; i++)); do
    local port=$((BASE_PORT + i))
    local out
    out=$(curl -s --max-time 0.5 "http://$ADDR:$port/status") || continue
    echo "$out" | jq -r '"узел \(.id): \(.state), term=\(.term), лидер=\(.leaderId), живые пиры=\(.alivePeers)"'
  done
}

cmd_rm() { cmd_stop; rm -rf "$DATA_DIR"; echo "Каталог $DATA_DIR очищен"; }

leader_port() {
  local i t out
  for ((t = 0; t < 15; t++)); do
    for ((i = 0; i < 64; i++)); do
      out=$(curl -s --max-time 0.5 "http://$ADDR:$((BASE_PORT + i))/status") || continue
      [[ $(jq -r .state <<<"$out") == Leader ]] && { echo $((BASE_PORT + i)); return 0; }
    done
    sleep 0.2
  done
  return 1
}

cmd_put() {
  local port i
  port=$(leader_port) || { echo "лидер не выбран (нет кворума?)"; exit 1; }
  for ((i = 1; i <= ${1:-1}; i++)); do
    curl -s --max-time 5 -w ' [%{http_code}]' -X POST "http://$ADDR:$port/query" \
      -d "{\"key\": \"команда-$i\", \"value\": $i}" | tr -d '\n'
    echo
  done
}

cmd_log() {
  local i port out
  for ((i = 0; i < 64; i++)); do
    port=$((BASE_PORT + i))
    out=$(curl -s --max-time 0.5 "http://$ADDR:$port/status") || continue
    curl -s --max-time 0.5 "http://$ADDR:$port/log" | jq -r --argjson i "$i" --arg state "$(jq -r .state <<<"$out")" \
      'if type == "array"
       then "узел \($i): \($state), записей=\(length)\(if length > 0 then ": " + (map("\(.key)=\(.value|tostring)") | join(", ")) else "" end)"
       else "узел \($i): \($state), ошибка=\(.error // "?")" end'
  done
}

check_node() {
  [[ -f "$DATA_DIR/size" ]] || { echo "нет запущенного кластера"; exit 1; }
  local cluster
  read -r cluster <"$DATA_DIR/size"
  [[ "$1" =~ ^[0-9]+$ ]] && (($1 < cluster)) ||
    { echo "нет узла $1: в кластере из $cluster узлы 0..$((cluster - 1))"; exit 1; }
}

node_pid() { cat "$DATA_DIR/node$1.pid" 2>/dev/null || true; }

cmd_start_node() {
  local id=$1 pid cluster
  check_node "$id"
  read -r cluster <"$DATA_DIR/size"
  pid=$(node_pid "$id")
  if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then echo "узел $id уже запущен (PID $pid)"; exit 1; fi

  launch "$id" "$cluster"
  echo "Узел $id запущен в новом окне (порт $((BASE_PORT + id)))"
}

cmd_stop_node() {
  local id=$1
  check_node "$id"
  if stop_node "$id"; then echo "Узел $id остановлен"; else echo "узел $id не запущен"; fi
}

case "${1:-}" in
  start) shift; cmd_start "${1:-3}" "${2:-}" ;;
  start-node) cmd_start_node "${2:-}" ;;
  stop-node) cmd_stop_node "${2:-}" ;;
  stop) cmd_stop ;;
  status) cmd_status ;;
  put) shift; cmd_put "${1:-1}" ;;
  log) cmd_log ;;
  rm) cmd_rm ;;
  *) echo "Использование: $0 {start [N] [CLUSTER]|start-node ID|stop-node ID|status|put [N]|log|stop|rm}"; exit 1 ;;
esac
