#!/bin/bash

# need to run this command below
# chmod +x startup.sh

echo "STARTING TSD PROCESSES"
# Start the tsd processes
./tsd master1_config.ini &
./tsd master2_config.ini &
./tsd master3_config.ini &

sleep 1

./tsd slave1_config.ini &
./tsd slave2_config.ini &
./tsd slave3_config.ini &

sleep 1

echo "STARTING SYNCHRONIZER PROCESSES"

./synchronizer synch1_config.ini &
./synchronizer synch2_config.ini &
./synchronizer synch3_config.ini &

sleep 1 

./synchronizer synch4_config.ini &
./synchronizer synch5_config.ini &
./synchronizer synch6_config.ini &

wait
