- Migrate Live Vessels (`/api/vessels`) from AISStream to Open Waters AIS
  (`wss://ais.openwaters.io/v1/stream` + `/v1/vessels` hybrid) with
  configurable `AIS_PROVIDER` cascading (`openwaters` -> `digitraffic` ->
  `aisstream`) and `config-error` classification for refused bounding boxes
  (#2253).
