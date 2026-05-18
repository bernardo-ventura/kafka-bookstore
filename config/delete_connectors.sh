#!/bin/bash

curl -X DELETE -H "Accept:application/json" -H  "Content-Type:application/json" http://connect:8083/connectors/jdbc-source-bookstore
curl -X DELETE -H "Accept:application/json" -H  "Content-Type:application/json" http://connect:8083/connectors/jdbc-postgresql-sink-bookstore
