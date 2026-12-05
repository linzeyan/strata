#!/bin/sh
# Run by the image on the first start of a primary: its standbys connect for replication from
# other containers, which the image's trust line (database `all`) does not cover. pg_basebackup
# copies the file, so a standby promoted later serves its own standby too.
echo "host replication all all trust" >>"$PGDATA/pg_hba.conf"
