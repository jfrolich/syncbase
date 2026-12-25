# run.sh SERVER RUNS NAME [env...]: the tests of sync.rs, many times
e=$1; n=$2; o=$PWD/probe/$3; shift 3; mkdir -p $o
for i in $(seq 1 $n); do
  if [ $e = blood ]; then cd blood/server-tests; else cd crates/syncbase-server; fi
  env "$@" SYNC_LOG=$o/$i.sync LD_PRELOAD=/tmp/slowsync.so $(cat /tmp/bin-$e) --test-threads 4 --nocapture > $o/$i.out 2>&1
  cd ../..; [ $e = blood ] || true
done
python3 .github/probe/read.py $o
