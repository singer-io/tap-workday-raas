# Changelog

## 2.2.3
  * Log the requested report URL, time to response and Workday request IDs for HTTP errors during discovery. [#50](https://github.com/singer-io/tap-workday-raas/pull/50)

## 2.2.2
  * Fixes deselected and unsupported fields being added back to records as null. Only selected fields missing from a Workday row are now emitted as null. [#48](https://github.com/singer-io/tap-workday-raas/pull/48)

## 2.2.1
  * Log sanitized, allowlisted response headers for HTTP errors during discovery to help diagnose report and schema request failures. [#49](https://github.com/singer-io/tap-workday-raas/pull/49)

## 2.2.0
  * Allow unknown nested fields in JSON records to be emitted from tap. This is to work around an [issue](https://qlik-dev.atlassian.net/browse/SAC-32816) with workday where their XSD does not match the JSON output of reports. [#47](https://github.com/singer-io/tap-workday-raas/pull/47)

## 2.1.3
  * Fixes discovery and syncs hanging until the job is stopped when Workday takes more than about 6 minutes to start sending a report. The report connection now sends TCP keepalive probes after 60 s of silence, so a load balancer or NAT gateway on the path does not drop it as idle. A connection that stops answering the probes fails after about 3.5 minutes instead of waiting forever. [#42](https://github.com/singer-io/tap-workday-raas/pull/42)

## 2.1.2
  * Fixes syncs failing with `Connection broken: IncompleteRead` when the connection drops mid-report. The report is requested again, up to 5 attempts with waits of 5 to 40 s, and the rows already sent are skipped only if they come back identical. If the report changed in between, the sync fails as before instead of sending duplicate rows.
  * Also retries HTTP 429, 502, 503 and 504, and connection attempts that fail or take longer than 30 s. Waiting for Workday to build and send the report has no time limit, as before. [#40](https://github.com/singer-io/tap-workday-raas/pull/40)

## 2.1.1
  * Fixes connection creation failing with `Unsupported Workday XSD datatype` errors by resolving XSD types generically from the report's schema instead of a fixed type list.
  * Unknown or unresolvable types now fall back to string instead of failing discovery. [#37](https://github.com/singer-io/tap-workday-raas/pull/37)

## 2.1.0
  * Adds OAuth 2.0 JWT Bearer Token authentication (`auth_method: jwt_bearer`), for Workday Integration System User / API client setups that sign a short-lived JWT assertion with an RSA private key instead of using a refresh token. [#36](https://github.com/singer-io/tap-workday-raas/pull/36)

## 2.0.0
  * Fixes decimal report fields being inferred as floating-point numbers by mapping `xsd:decimal` fields to `singer.decimal` strings to preserve precision.
  * Fixes connection creation for Workday reports containing `wd:RichText` fields by mapping them to string fields. [#35](https://github.com/singer-io/tap-workday-raas/pull/35)

## 1.3.0
  * Adds OAuth 2.0 authentication support, including hostname + tenant token endpoint derivation, HTTP Basic authentication for token refresh, and rotating refresh token persistence.
  * Adds backward-compatible HTTP Basic authentication alongside OAuth 2.0, so existing username/password connections continue to work. Authentication mode is selected automatically based on the configured credentials. [#32](https://github.com/singer-io/tap-workday-raas/pull/32)

## 1.2.1
  * Makes JSON fields nullable and adds tests. Updates requests, ijson and singer-python versions [#29](https://github.com/singer-io/tap-workday-raas/pull/29)
  * Validation for duplicate report name
  * Check access of report url [#27](https://github.com/singer-io/tap-workday-raas/pull/27)

## 1.2.0
  * Updates backoff, requests and singer-python versions [#21](https://github.com/singer-io/tap-workday-raas/pull/21)

## 1.1.0
  * Bump ijson version for python 3.12 compatibility [#22](https://github.com/singer-io/tap-workday-raas/pull/22)

## 1.0.4
  * Bump dependency versions for compliance [#18](https://github.com/singer-io/tap-workday-raas/pull/18)

## 1.0.3
  * Dependabot update [#15](https://github.com/singer-io/tap-workday-raas/pull/15)

## 1.0.2
  * Updates ijson version [#13](https://github.com/singer-io/tap-workday-raas/pull/13)
## 1.0.1
  * Added Fix for boolean transformation of `0` and `1` string characters [#10](https://github.com/singer-io/tap-workday-raas/pull/10)
  * Added unit test for boolean evaluation
  * Updated CircleCi Config to resolve python version incompatibility issue

## 1.0.0
  * Bumping to 1.0.0 for GA release

## 0.1.0
  * Adds support for nested objects [#2](https://github.com/singer-io/tap-workday-raas/pull/2)
