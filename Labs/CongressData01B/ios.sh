#!/bin/bash
set -eu
: "${PHONE:?set simulator UDID}" "${TABLET:?set simulator UDID}"
mkdir -p private
xcrun --sdk iphonesimulator swiftc -O -target arm64-apple-ios17.0-simulator Bench.swift -o private/Bench
for device in phone tablet;do
 udid=$PHONE
 if [ "$device" = tablet ];then udid=$TABLET;fi
 for mode in A B C D;do
 xcrun simctl spawn "$udid" "$PWD/private/Bench" "$PWD/out" "$mode" >"private/$device-$mode.csv"
 done
done
