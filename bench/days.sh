#!/bin/bash
# days.sh "SEEDS" "SETUPS" OUT.tsv: bad days for three servers that take over from each other (faults.sh), JOBS (4) of them at a
# time. The same seed means the same faults at the same moments for each setup. Setups, all by default (""):
#   densor         a group of three
#   densor-log     the same, and each server has a log on disk that it writes once a second
#   valkey redis redict keydb dragonfly   a primary, two replicas and three Sentinels, with the settings that they come with
#   valkey-min redis-min     with min-replicas-to-write 1 and min-replicas-max-lag 10, as the documents of both advise
#   valkey-wait redis-wait   as -min, and clients send WAIT 1 after each change and count it only when a replica confirmed it
# OUT gets the line of `densor-bench faults` for each day, with setup and seed in front. In the folder OUT without .tsv stands
# what happened when, for each tenth of a second. SECS_A_DAY=60.
HERE=$(cd "$(dirname "$0")" && pwd)
SEEDS=$1 SETUPS=${2:-densor densor-log valkey valkey-min valkey-wait redis redis-min redis-wait redict keydb dragonfly} OUT=$3
LOGS=${OUT%.tsv}; mkdir -p "$LOGS"
day() {
  local setup=$1 seed=$2 kind=${1%-min} more= args=(); kind=${kind%-wait}
  case $setup in
    *-min) more="--min-replicas-to-write 1 --min-replicas-max-lag 10" ;;
    *-wait) more="--min-replicas-to-write 1 --min-replicas-max-lag 10" args=(--wait 1) ;;
    # They ask the group as they would ask a Sentinel.
    densor*) args=(--sentinels 6379) ;;
  esac
  local d=${DATA:-/var/tmp}/densor-day-$setup-$seed; mkdir -p "$d"
  OUT=$d MORE=$more timeout $((${SECS_A_DAY:-60} + 240)) "$HERE/faults.sh" $kind --seconds ${SECS_A_DAY:-60} --seed $seed --name $setup \
    --timeline "$LOGS/$setup-$seed.tsv" "${args[@]}" > "$LOGS/$setup-$seed.line" 2> "$LOGS/$setup-$seed.txt"
  tail -n +2 "$LOGS/$setup-$seed.line" | sed "s/^/$setup\t$seed\t/"
}
export -f day; export HERE LOGS SECS_A_DAY DATA
[ -s "$OUT" ] || printf 'setup\tseed\tserver\tfaults\tof_leader\tanswered\tunknown\treads\tlost\ttwice\told_answers\tcounter_lost\trefused_but_there\tsame_everywhere\tmedian_gap_ms\tlongest_gap_ms\n' > "$OUT"
for seed in $SEEDS; do for setup in $SETUPS; do echo "$setup $seed"; done; done | xargs -P ${JOBS:-4} -L 1 bash -c 'day $0 $1' >> "$OUT"
