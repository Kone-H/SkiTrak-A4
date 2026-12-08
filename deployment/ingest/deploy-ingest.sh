#!/usr/bin/env bash
# [Mac] Builds server-v2 once and deploys the WAR to every ingest instance.
#
#   usage:  KEY=~/labsuser.pem ./deploy-ingest.sh <ip1> [<ip2> ...]
#
# Assumes the A1 setup on each instance: Tomcat 9 in /opt/tomcat9 owned by ec2-user,
# and /opt/tomcat9/bin/setenv.sh created from setenv.sh.template.
set -euo pipefail
: "${KEY:?set KEY to your .pem file}"
[ $# -ge 1 ] || { echo "usage: KEY=... $0 <ip> [<ip> ...]"; exit 1; }

HERE="$(cd "$(dirname "$0")" && pwd)"
( cd "$HERE/../../server-v2" && mvn -q clean package )
WAR="$HERE/../../server-v2/target/ski-servlet.war"

for ip in "$@"; do
  echo "== $ip"
  scp -i "$KEY" -o StrictHostKeyChecking=accept-new "$WAR" "ec2-user@$ip:/tmp/ski-servlet.war"
  ssh -i "$KEY" "ec2-user@$ip" '
    set -e
    /opt/tomcat9/bin/shutdown.sh >/dev/null 2>&1 || true
    sleep 3
    sudo rm -rf /opt/tomcat9/webapps/ski-servlet /opt/tomcat9/webapps/ski-servlet.war /opt/tomcat9/work/Catalina/localhost/ski-servlet
    cp /tmp/ski-servlet.war /opt/tomcat9/webapps/
    /opt/tomcat9/bin/startup.sh >/dev/null
    for i in $(seq 1 30); do
      curl -sf localhost:8080/ski-servlet/health && echo && exit 0
      sleep 2
    done
    echo "health check did not answer - see /opt/tomcat9/logs/catalina.out"; exit 1'
done
