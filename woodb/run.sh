#!/bin/bash

export PATH=$PATH:/usr/local/go/bin
go build
mv woodb package/bin/woodb
cd package/bin
./woodb
