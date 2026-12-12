@echo off
title Slope Walk - Sony Head Tracker Bridge
cd /d "%~dp0"
if exist "sony-head-tracker\sony-head-tracker.exe" (
  echo Starting Sony Head Tracker...
  start "" "sony-head-tracker\sony-head-tracker.exe"
) else (
  echo Note: sony-head-tracker.exe not found in tools\sony-head-tracker\
  echo Download the Windows zip from https://github.com/NicholasSlattery/sony-head-tracker/releases
)
echo Starting WebSocket bridge on ws://127.0.0.1:4244 (listening on UDP 127.0.0.1:4243)...
node "%~dp0headtrack-bridge.mjs" %*
pause
