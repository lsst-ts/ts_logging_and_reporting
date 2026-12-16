# All calls to EFD from Nightly Digest

Every call is synchronous.

Checked against `develop` at `e3645ca` and `rubin_nights` v0.19.1. Most of these queries are built in `rubin_nights`, so recheck this file when we change the `rubin-nights` pin in `conda/meta.yaml`.

## Which EFD we query

- Summit, usdf-rsp and usdf-rsp-dev query the USDF EFD.
- Summit used to query the summit EFD. `rubin_nights` is still set up to fall back to the summit EFD when the USDF EFD is not available.
- Base queries the base EFD.

The query templates below show the InfluxQL built by `rubin_nights.InfluxQueryClient`; `{t_start.utc.isot}`, `{t_end.utc.isot}`, and other brace-delimited values are runtime substitutions. A `select_time_series` index clause is included only when the index is truthy.

## Rubin Nights Context Adapter

### `adapters/rubin_nights_context.py`

- Our Rubin Nights Context adapter calls `rubin_nights`'s get_consolidated_messages(.. clients)
  - uses efd, narrativelog, exposurelog, obsenv

### `rubin_nights/scriptqueue.py`

- get_script_status (per scriptqueue)

    ```python
    topic = "lsst.sal.ScriptQueue.logevent_summaryState"
    fields = ["salIndex", "summaryState"]
    dd: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
    ```

    ```sql
    SELECT salIndex, summaryState FROM "lsst.sal.ScriptQueue.logevent_summaryState" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

    When the helper checks individual queues after finding ENABLED events, it also sends:

    ```sql
    SELECT salIndex, summaryState FROM "lsst.sal.ScriptQueue.logevent_summaryState" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue}
    ```

    - get_script_stream (multiple times)

        ```python
        topic = "lsst.sal.Script.logevent_description"
        fields = ["classname", "description", "salIndex"]
        scriptdescription: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
        ```

        ```sql
        SELECT classname, description, salIndex FROM "lsst.sal.Script.logevent_description" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
        ```

        ```python
        topic = "lsst.sal.Script.command_configure"
        fields = ["blockId", "config", " executionId", "salIndex"]
        scriptconfig: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
        ```

        ```sql
        SELECT blockId, config,  executionId, salIndex FROM "lsst.sal.Script.command_configure" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
        ```

    - get_script_state (multiple times)

        ```python
        topic = "lsst.sal.ScriptQueue.logevent_script"
        fields = [
                "blockId",
                "path",
                "processState",
                "scriptState",
                "salIndex",
                "scriptSalIndex",
                "timestampProcessStart",
                "timestampConfigureStart",
                "timestampConfigureEnd",
                "timestampRunStart",
                "timestampProcessEnd",
        ]
        scripts: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end, index=queue_index)
        ```

        InfluxQL (the `salIndex` clause is omitted when `queue_index` is `None`):

        ```sql
        SELECT blockId, path, processState, scriptState, salIndex, scriptSalIndex, timestampProcessStart, timestampConfigureStart, timestampConfigureEnd, timestampRunStart, timestampProcessEnd FROM "lsst.sal.ScriptQueue.logevent_script" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue_index}
        ```

---

- get_scriptqueue_tracebacks(efd)

    ```python
    query = 'select message, traceback, salIndex from "lsst.sal.Script.logevent_logMessage"'
    query += f"where time >= '{t_start.isot}Z' and time <= '{t_end.isot}Z' and traceback != ''"
    traceback_messages: pd.DataFrame = efd_client.query(query)
    ```

    Exact raw query string passed to `query` (note the missing space before `where` in the installed helper):

    ```sql
    select message, traceback, salIndex from "lsst.sal.Script.logevent_logMessage"where time >= '{t_start.isot}Z' and time <= '{t_end.isot}Z' and traceback != ''
    ```


- get_scheduler_configs(efd, obsenv)

    ```python
    # The configurationApplied event should happen with every scheduler Enable.
    topic = "lsst.sal.Scheduler.logevent_configurationApplied"
    fields = ["SchedulerId", "configurations", "salIndex", "schemaVersion", "url", "version"]
    conf_start: pd.DataFrame = efd_client.select_top_n(
        topic, fields, num=1, time_cut=t_start, index=queue
    )
    ```

    ```sql
    SELECT SchedulerId, configurations, salIndex, schemaVersion, url, version FROM "lsst.sal.Scheduler.logevent_configurationApplied" WHERE time <= '{t_start.utc.isot}Z' AND salIndex = {queue} GROUP BY * ORDER BY DESC LIMIT 1
    ```

    ```python
    conf: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end, index=queue)
    ```

    ```sql
    SELECT SchedulerId, configurations, salIndex, schemaVersion, url, version FROM "lsst.sal.Scheduler.logevent_configurationApplied" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue}
    ```

    ```python
    # Scheduler dependency information is updated independently of obsenv.
    topic = "lsst.sal.Scheduler.logevent_dependenciesVersions"
    fields = [
        "cloudModel",
        "downtimeModel",
        "seeingModel",
        "skybrightnessModel",
        "observatoryLocation",
        "observatoryModel",
        "scheduler",
        "salIndex",
        "version",
    ]
    deps_start: pd.DataFrame = efd_client.select_top_n(
        topic, fields, num=1, time_cut=Time(conf.index[0]), index=queue
    )
    ```

    ```sql
    SELECT cloudModel, downtimeModel, seeingModel, skybrightnessModel, observatoryLocation, observatoryModel, scheduler, salIndex, version FROM "lsst.sal.Scheduler.logevent_dependenciesVersions" WHERE time <= '{Time(conf.index[0]).utc.isot}Z' AND salIndex = {queue} GROUP BY * ORDER BY DESC LIMIT 1
    ```

    ```python
    deps: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end, index=queue)
    ```

    ```sql
    SELECT cloudModel, downtimeModel, seeingModel, skybrightnessModel, observatoryLocation, observatoryModel, scheduler, salIndex, version FROM "lsst.sal.Scheduler.logevent_dependenciesVersions" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue}
    ```

    The obsenv queries go to the `lsst.obsenv` database, on the same InfluxDB server as the `efd` database.

    ```python
    # Also find the obsenv
    topic = "lsst.obsenv.summary"
    fields = ["summit_extras", "summit_utils", "ts_standardscripts", "ts_externalscripts", "ts_config_ocs"]
    obsenv_start: pd.DataFrame = obsenv_client.select_top_n(
        topic, fields, num=1, time_cut=Time(sched_config.index[0])
    )
    ```

    ```sql
    SELECT summit_extras, summit_utils, ts_standardscripts, ts_externalscripts, ts_config_ocs FROM "lsst.obsenv.summary" WHERE time <= '{Time(sched_config.index[0]).utc.isot}Z' GROUP BY * ORDER BY DESC LIMIT 1
    ```

    ```python
    obsenv: pd.DataFrame = obsenv_client.select_time_series(topic, fields, Time(sched_config.index[0]), t_end)
    ```

    ```sql
    SELECT summit_extras, summit_utils, ts_standardscripts, ts_externalscripts, ts_config_ocs FROM "lsst.obsenv.summary" WHERE time >= '{Time(sched_config.index[0]).utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

- get_narrative_and_errors(efd, narrativelog)

    ```python
    messages = narrative_log_client.query_log(t_start, t_end)
    topic = "lsst.sal.Scheduler.logevent_observatoryStatus"
    fields = ["status", "note", "statusLabels"]
    obs_status_messages: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end, index=1)
    ```

    ```sql
    SELECT status, note, statusLabels FROM "lsst.sal.Scheduler.logevent_observatoryStatus" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = 1
    ```

    ```python
    # also fetch previous message, to capture incoming state.
    prev_obs_status_messages: pd.DataFrame = efd_client.select_top_n(
        topic, fields, num=1, time_cut=t_start, index=1
    )
    ```

    ```sql
    SELECT status, note, statusLabels FROM "lsst.sal.Scheduler.logevent_observatoryStatus" WHERE time <= '{t_start.utc.isot}Z' AND salIndex = 1 GROUP BY * ORDER BY DESC LIMIT 1
    ```

  - get_error_codes

    ```python
    topics = efd_client.get_topics()
    ```

    ```sql
    show measurements
    ```

    ```python
    df: pd.DataFrame = efd_client.select_time_series(topic, ["errorCode", "errorReport"], t_start, t_end)
    ```

    (once for each discovered topic containing `errorCode`):

    ```sql
    SELECT errorCode, errorReport FROM "{topic}" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

  - get_all_tracebacks

    ```python
    topics = efd_client.get_topics()
    ```

    ```sql
    show measurements
    ```

    ```python
    log_topics = [t for t in topics if "logMessage" in t and t != "lsst.sal.Script.logevent_logMessage"]
    # for topic in log_topics:
    query = f'select * from "{topic}"'
    query += f"where time >= '{t_start.isot}Z' and time <= '{t_end.isot}Z' and traceback != ''"
    traceback_messages: pd.DataFrame = efd_client.query(query)
    ```

    (once for each discovered topic containing `logMessage`, whether or not it has a traceback):

    ```sql
    select * from "{topic}"where time >= '{t_start.isot}Z' and time <= '{t_end.isot}Z' and traceback != ''
    ```


- get_exposure_info(efd, exposurelog)

    ```python
    # Find exposure information - Simonyi Tel
    topic = "lsst.sal.MTCamera.logevent_endOfImageTelemetry"
    fields = [
        "imageName",
        "imageIndex",
        "exposureTime",
        "darkTime",
        "measuredShutterOpenTime",
        "additionalValues",
        "timestampAcquisitionStart",
        "timestampDateEnd",
        "timestampDateObs",
    ]
    image_acquisition_mt: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
    ```

    ```sql
    SELECT imageName, imageIndex, exposureTime, darkTime, measuredShutterOpenTime, additionalValues, timestampAcquisitionStart, timestampDateEnd, timestampDateObs FROM "lsst.sal.MTCamera.logevent_endOfImageTelemetry" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

    ```python
    topic = "lsst.sal.CCCamera.logevent_endOfImageTelemetry"
    fields = [
        "imageName",
        "imageIndex",
        "exposureTime",
        "darkTime",
        "measuredShutterOpenTime",
        "additionalValues",
        "timestampAcquisitionStart",
        "timestampDateEnd",
        "timestampDateObs",
    ]
    image_acquisition_cc: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
    ```

    ```sql
    SELECT imageName, imageIndex, exposureTime, darkTime, measuredShutterOpenTime, additionalValues, timestampAcquisitionStart, timestampDateEnd, timestampDateObs FROM "lsst.sal.CCCamera.logevent_endOfImageTelemetry" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

    ```python
    # Find exposure information - Aux Tel
    topic = "lsst.sal.ATCamera.logevent_endOfImageTelemetry"
    fields = [
        "imageName",
        "imageIndex",
        "exposureTime",
        "darkTime",
        "measuredShutterOpenTime",
        "additionalValues",
        "timestampAcquisitionStart",
        "timestampDateEnd",
        "timestampDateObs",
    ]
    image_acquisition_at: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
    ```

    ```sql
    SELECT imageName, imageIndex, exposureTime, darkTime, measuredShutterOpenTime, additionalValues, timestampAcquisitionStart, timestampDateEnd, timestampDateObs FROM "lsst.sal.ATCamera.logevent_endOfImageTelemetry" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

- block_names =

    ```python
    topic = "lsst.sal.Scheduler.command_addBlock"
    block_names = endpoints["efd"].select_time_series(topic, ["id", "salIndex"], t_start, t_end, index=None)
    ```

    ```sql
    SELECT id, salIndex FROM "lsst.sal.Scheduler.command_addBlock" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
    ```

## Rubin Nights Dome Adapter

*adapters/rubin_nights_dome.py*

Calls rubin_nights/observatory_status.py::get_dome_open_close(efd client)

```python
open_query = (
    "SELECT positionActual0, positionActual1, "
    "positionCommanded0, positionCommanded1 FROM "
    '"lsst.sal.MTDome.apertureShutter" WHERE '
    f"time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' "
    "AND (abs(positionCommanded0) = 100 and abs(positionCommanded1) = 100) "
    "AND (abs(positionActual0) >= 25 and abs(positionActual0) <= 85) "
    "and (abs(positionActual1) >= 25 and abs(positionActual1) <= 85)"
)
dome_shutter_open: pd.DataFrame = efd_client.query(open_query)
```

```sql
SELECT positionActual0, positionActual1, positionCommanded0, positionCommanded1 FROM "lsst.sal.MTDome.apertureShutter" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND (abs(positionCommanded0) = 100 and abs(positionCommanded1) = 100) AND (abs(positionActual0) >= 25 and abs(positionActual0) <= 85) and (abs(positionActual1) >= 25 and abs(positionActual1) <= 85)
```

The dome closes a bit faster than it opens, so the close query uses a wider range of `positionActual` values:

```python
close_query = (
    "SELECT positionActual0, positionActual1, "
    "positionCommanded0, positionCommanded1 FROM "
    '"lsst.sal.MTDome.apertureShutter" WHERE '
    f"time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' "
    "AND (abs(positionCommanded0) = 0 and abs(positionCommanded1) = 0) "
    "AND (abs(positionActual0) >= 25 and abs(positionActual0) <= 85) "
    "and (abs(positionActual1) >= 25 and abs(positionActual1) <= 85)"
)
dome_shutter_close: pd.DataFrame = efd_client.query(close_query)
```

```sql
SELECT positionActual0, positionActual1, positionCommanded0, positionCommanded1 FROM "lsst.sal.MTDome.apertureShutter" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND (abs(positionCommanded0) = 0 and abs(positionCommanded1) = 0) AND (abs(positionActual0) >= 25 and abs(positionActual0) <= 85) and (abs(positionActual1) >= 25 and abs(positionActual1) <= 85)
```

## Rubin Nights Observatory Status Adapter

*adapters/rubin_nights_obs_status.py*

uses self._efd_client.select_time_series

```python
OBS_STATUS_TOPIC = "lsst.sal.Scheduler.logevent_observatoryStatus"
OBS_STATUS_FIELDS = ["status", "note", "statusLabels"]
SALINDEX = 1
frame = self._efd_client.select_time_series(OBS_STATUS_TOPIC, OBS_STATUS_FIELDS, t_start, t_end, SALINDEX)
```

```sql
SELECT status, note, statusLabels FROM "lsst.sal.Scheduler.logevent_observatoryStatus" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = 1
```

Rubin Nights observatory status adapter does not actually use rubin_nights, just an efd client which we are currently getting from rubin_nights.

## Visit Overhead Adapter

*adapters/visit_overhead.py*

The adapter loads exposures, augments the visit data, then calls `add_model_slew_times`, which uses `get_tma_limits` to retrieve mount settings.

Elevation settings:

```python
topic = "lsst.sal.MTMount.logevent_elevationControllerSettings"
el_mapping = {
    "minL1Limit": "altitude_minpos",
    "maxL1Limit": "altitude_maxpos",
    "maxMoveVelocity": "altitude_maxspeed",
    "maxMoveAcceleration": "altitude_accel",
    "maxMoveJerk": "altitude_jerk",
}
fields = list(el_mapping.keys())
elevation_start: pd.DataFrame = efd_client.select_top_n(topic, fields, num=1, time_cut=t_start)
```

```sql
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_elevationControllerSettings" WHERE time <= '{t_start.utc.isot}Z' GROUP BY * ORDER BY DESC LIMIT 1
```

```python
elevation: pd.DataFrame = efd_client.select_time_series(topic, fields, t_start, t_end)
```

```sql
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_elevationControllerSettings" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
```

Azimuth settings:

```python
topic = "lsst.sal.MTMount.logevent_azimuthControllerSettings"
az_mapping = {
    "minL1Limit": "azimuth_minpos",
    "maxL1Limit": "azimuth_maxpos",
    "maxMoveVelocity": "azimuth_maxspeed",
    "maxMoveAcceleration": "azimuth_accel",
    "maxMoveJerk": "azimuth_jerk",
}
fields = list(az_mapping.keys())
azimuth_start = efd_client.select_top_n(topic, fields, num=1, time_cut=t_start)
```

```sql
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_azimuthControllerSettings" WHERE time <= '{t_start.utc.isot}Z' GROUP BY * ORDER BY DESC LIMIT 1
```

```python
azimuth = efd_client.select_time_series(topic, fields, t_start, t_end)
```

```sql
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_azimuthControllerSettings" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
```

## What do the efd calls look like

### select_top_n

selects `num` most recent rows at or before `time_cut`; `rubin_nights` calls shown above request `num=1`.
The client appends `GROUP BY * ORDER BY DESC LIMIT num`, grouping by all tags rather than only `salIndex`.

### select_time_series

checks that the topic exists, then selects within inclusive time bounds. A truthy `index` adds `AND salIndex = index`; `None` (and `0`) leaves the query unfiltered by SAL index.

### query

sends raw query, response with dataframe

### get_topics()

query = 'show measurements'

Sent once per client and then remembered, so it is not repeated on every refresh.

## Why are we newly making calls every 5 minutes

Part of our backend refactor was the introduction of the RefreshWorker to keep our Redis Cache updated. Scientific Nightly Digest (public, nightlydigest.lsst.cloud) will also fetch data via a Producer to generate static files serving the public frontend.

### RefreshWorker

*run_refresh_worker.py*
*refresh_worker.py*
[The refresh worker](service-adapter-infrastructure.md#12-the-refresh-worker)

Every five minutes (configurable) we refresh the current dayobs set of data for every CachedAdapter (also listed above in /adapters/)
Each adapter's `refresh(dayobs)` is called, and this is what eventually calls `fetch_one_run()`

These queries aren't in addition to normal user load, but essentially replacing them. A user visiting the context feed page for the current dayobs (or any dayobs which is cached, which will at a minimum be from now back until the deployment was updated) doesn't make a single query to EFD. We trade off a bit of steady-state load for response time and spike prevention.
The RefreshWorker is now live with our backend refactor at all of our internal deployment locations.

Each refresh sends roughly 150 queries per deployment, one at a time. About 120 of those are the context feed's error code and traceback queries, which are sent once per topic. This is an estimate from the number of topics in `ts_xml`.

### Producer - static file generator

*scripts/generate_static_files.py*

On a configurable schedule (currently hourly) we generate or update files to store in GCP buckets where our public front end will access data from.
Public front end will not directly call any backend functionality.
Calls our backend url endpoints rather than our CachedAdapters or any internal logic.

The SND producer doesn't cause any meaningful upstream queries at all, since all the data it is fetching is cached (after the first time it runs per deployment).
Even if it runs as often as every 5 minutes, the RefreshWorker will have initiated caching of the data before or at the same time as the SND needs to create the files.

## Just the influxql calls

The timeframe for all of these will just be a single dayobs as the refresh worker will call every five minutes for the current day.
The context feed queries run 6 hours past the end of the dayobs. A user request for several past dayobs that are not cached yet uses one set of queries covering all of them.

```sql
show measurements
SELECT salIndex, summaryState FROM "lsst.sal.ScriptQueue.logevent_summaryState" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT salIndex, summaryState FROM "lsst.sal.ScriptQueue.logevent_summaryState" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue}
SELECT classname, description, salIndex FROM "lsst.sal.Script.logevent_description" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT blockId, config,  executionId, salIndex FROM "lsst.sal.Script.command_configure" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT blockId, path, processState, scriptState, salIndex, scriptSalIndex, timestampProcessStart, timestampConfigureStart, timestampConfigureEnd, timestampRunStart, timestampProcessEnd FROM "lsst.sal.ScriptQueue.logevent_script" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue_index}
select message, traceback, salIndex from "lsst.sal.Script.logevent_logMessage"where time >= '{t_start.isot}Z' and time <= '{t_end.isot}Z' and traceback != ''
SELECT SchedulerId, configurations, salIndex, schemaVersion, url, version FROM "lsst.sal.Scheduler.logevent_configurationApplied" WHERE time <= '{t_start.utc.isot}Z' AND salIndex = {queue} GROUP BY * ORDER BY DESC LIMIT 1
SELECT SchedulerId, configurations, salIndex, schemaVersion, url, version FROM "lsst.sal.Scheduler.logevent_configurationApplied" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue}
SELECT cloudModel, downtimeModel, seeingModel, skybrightnessModel, observatoryLocation, observatoryModel, scheduler, salIndex, version FROM "lsst.sal.Scheduler.logevent_dependenciesVersions" WHERE time <= '{Time(conf.index[0]).utc.isot}Z' AND salIndex = {queue} GROUP BY * ORDER BY DESC LIMIT 1
SELECT cloudModel, downtimeModel, seeingModel, skybrightnessModel, observatoryLocation, observatoryModel, scheduler, salIndex, version FROM "lsst.sal.Scheduler.logevent_dependenciesVersions" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = {queue}
SELECT summit_extras, summit_utils, ts_standardscripts, ts_externalscripts, ts_config_ocs FROM "lsst.obsenv.summary" WHERE time <= '{Time(sched_config.index[0]).utc.isot}Z' GROUP BY * ORDER BY DESC LIMIT 1
SELECT summit_extras, summit_utils, ts_standardscripts, ts_externalscripts, ts_config_ocs FROM "lsst.obsenv.summary" WHERE time >= '{Time(sched_config.index[0]).utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT status, note, statusLabels FROM "lsst.sal.Scheduler.logevent_observatoryStatus" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = 1
SELECT status, note, statusLabels FROM "lsst.sal.Scheduler.logevent_observatoryStatus" WHERE time <= '{t_start.utc.isot}Z' AND salIndex = 1 GROUP BY * ORDER BY DESC LIMIT 1
SELECT errorCode, errorReport FROM "{topic}" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
select * from "{topic}"where time >= '{t_start.isot}Z' and time <= '{t_end.isot}Z' and traceback != ''
SELECT imageName, imageIndex, exposureTime, darkTime, measuredShutterOpenTime, additionalValues, timestampAcquisitionStart, timestampDateEnd, timestampDateObs FROM "lsst.sal.MTCamera.logevent_endOfImageTelemetry" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT imageName, imageIndex, exposureTime, darkTime, measuredShutterOpenTime, additionalValues, timestampAcquisitionStart, timestampDateEnd, timestampDateObs FROM "lsst.sal.CCCamera.logevent_endOfImageTelemetry" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT imageName, imageIndex, exposureTime, darkTime, measuredShutterOpenTime, additionalValues, timestampAcquisitionStart, timestampDateEnd, timestampDateObs FROM "lsst.sal.ATCamera.logevent_endOfImageTelemetry" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT id, salIndex FROM "lsst.sal.Scheduler.command_addBlock" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT positionActual0, positionActual1, positionCommanded0, positionCommanded1 FROM "lsst.sal.MTDome.apertureShutter" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND (abs(positionCommanded0) = 100 and abs(positionCommanded1) = 100) AND (abs(positionActual0) >= 25 and abs(positionActual0) <= 85) and (abs(positionActual1) >= 25 and abs(positionActual1) <= 85)
SELECT positionActual0, positionActual1, positionCommanded0, positionCommanded1 FROM "lsst.sal.MTDome.apertureShutter" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND (abs(positionCommanded0) = 0 and abs(positionCommanded1) = 0) AND (abs(positionActual0) >= 25 and abs(positionActual0) <= 85) and (abs(positionActual1) >= 25 and abs(positionActual1) <= 85)
SELECT status, note, statusLabels FROM "lsst.sal.Scheduler.logevent_observatoryStatus" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z' AND salIndex = 1
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_elevationControllerSettings" WHERE time <= '{t_start.utc.isot}Z' GROUP BY * ORDER BY DESC LIMIT 1
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_elevationControllerSettings" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_azimuthControllerSettings" WHERE time <= '{t_start.utc.isot}Z' GROUP BY * ORDER BY DESC LIMIT 1
SELECT minL1Limit, maxL1Limit, maxMoveVelocity, maxMoveAcceleration, maxMoveJerk FROM "lsst.sal.MTMount.logevent_azimuthControllerSettings" WHERE time >= '{t_start.utc.isot}Z' AND time <= '{t_end.utc.isot}Z'
```

## Known concern: the CSC traceback query

`get_all_tracebacks` is bounded in time but has no row limit, and it uses `SELECT *`. On a night when one CSC logged about 300 errors per second, it returned 6.1 GB and crashed our backend. The query is in `rubin_nights`, and the problem is tracked in [SSW-2977](https://rubinobs.atlassian.net/browse/SSW-2977).
