#!/bin/bash
# upstream.sh up|down DIR [FDB_PROCESSES]: DeepSeek's services and FoundationDB over
# TCP, with data in the new directory DIR. See docs/SYSTEM_COMPARISON.md.
B=$UPSTREAM/build/bin; F=$UPSTREAM/fdb; ulimit -n $(ulimit -Hn); W=$2; A=$(hostname -I | cut -d" " -f1)
if [ "$1" = down ]; then kill $(cat $W/pids) 2>/dev/null; sleep 2; exit; fi
mkdir -p $W/{fdb,log,cfg,data1,data2,data3,data4}; : > $W/pids
export LD_PRELOAD=$UPSTREAM/shim/libnoverbs.so
run(){ local n=$1; shift; "$@" >$W/log/$n.out 2>&1 & echo $! >> $W/pids; }
echo "test:test@$A:4500" > $W/fdb/fdb.cluster; C=$W/fdb/fdb.cluster
N=${3:-1}
for i in $(seq 0 $((N-1))); do c=unset; [ $N -gt 1 ] && c=$(echo storage transaction stateless stateless | cut -d' ' -f$((i+1)))
 mkdir -p $W/fdb/$i; run fdb$i $F/fdbserver -p auto:$((4500+i)) -d $W/fdb/$i -L $W/log -C $C -c $c --knob-min_available_space_ratio=0.0; done
sleep 3; $F/fdbcli -C $C --exec "configure new single ${ENGINE:-ssd}" --timeout 20; sleep 3; $F/fdbcli -C $C --exec "status minimal" --timeout 20
IB='[ib_devices]
allow_no_usable_devices = true'
LOG='[[common.log.categories]]
categories = [ "." ]
handlers = [ "normal" ]
[[common.log.handlers]]
async = true
name = "normal"
start_level = "NONE"
writer_type = "FILE"
file_path = "{{ env.LOG_FILE }}"'
GR='[[server.base.groups]]
network_type = "TCP"
[server.base.groups.listener]
listen_port = {{ env.PORT }}
[[server.base.groups]]
network_type = "TCP"
[server.base.groups.listener]
listen_port = 0'
MG="mgmtd_server_addresses = [ 'TCP://$A:8100' ]"
cd $W/cfg
TOKEN=AACrRaoN8QDNZwFR2wDviSOi
cat > admin.toml <<X
log = 'WARN:normal; normal=file:path=cli.log,async=true,sync_level=ERR'
cluster_id = 'cmp'
$IB
[fdb]
clusterFile = '$C'
[mgmtd_client]
$MG
[meta_client]
network_type = 'TCP'
[user_info]
uid = 0
gid = 0
token = '$TOKEN'
X
printf "$LOG\n$GR\n" > mgmtd.toml; printf "[server.service]\nallow_heartbeat_from_unregistered = true\n" >> mgmtd.toml
printf "cluster_id = 'cmp'\n$IB\n[kv_engine.fdb]\nclusterFile = '$C'\n" > mgmtd_l.toml
printf "$LOG\n$GR\n[server.mgmtd_client]\n$MG\n[server.kv_engine.fdb]\nclusterFile = '$C'\n[server.meta]\n$META_EXTRA\n" > meta.toml
printf "$LOG\n$GR\n[server.mgmtd]\n$MG\n[server.targets]\ntarget_paths = [ '$W/data1' ]\nallow_disk_without_uuid = true\n[server.buffer_pool]\nrdmabuf_count = 16\nbig_rdmabuf_count = 2\n" > storage.toml
printf "cluster_id = 'cmp'\n$IB\n[mgmtd_client]\n$MG\n" > l.toml
app(){ printf "allow_empty_node_id = false\nnode_id = $1\n" > app$1.toml; }
app 1; app 51; app 10001
X="$B/admin_cli --cfg $W/cfg/admin.toml --"
echo "$X" > $W/cli
$X user-add --root --admin --token $TOKEN 0 root
$X init-cluster --mgmtd mgmtd.toml --meta meta.toml --storage storage.toml --skip-config-check 1 524288 4
LOG_FILE=$W/log/mgmtd.log PORT=8100 run mgmtd $B/mgmtd_main --app_cfg app1.toml --launcher_cfg mgmtd_l.toml --cfg mgmtd.toml; sleep 4
LOG_FILE=$W/log/storage.log PORT=0 run storage $B/storage_main --app_cfg app10001.toml --launcher_cfg l.toml --cfg storage.toml
LOG_FILE=$W/log/meta.log PORT=0 run meta $B/meta_main --app_cfg app51.toml --launcher_cfg l.toml --cfg meta.toml
sleep 12; $X list-nodes
echo ChainId,TargetId > chains.csv; echo ChainId > table.csv
for i in 1 2 3 4; do t=10001010$i; $X create-target --node-id 10001 --disk-index 0 --target-id $t --chain-id $t --use-new-chunk-engine; echo $t,$t >> chains.csv; echo $t >> table.csv; done
$X upload-chains chains.csv; $X upload-chain-table 1 table.csv --desc cr; sleep 15; $X list-chains; $X mkdir --perm 0777 bench
