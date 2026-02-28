#!/bin/bash
echo "Initializing Hive..."
hive -f /app/hive/create_tables.sql
echo "Hive initialized."
