/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using Newtonsoft.Json.Linq;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Maps a Kafka alert record (JSON payload + record headers) onto the
    /// platform independent <see cref="KafkaAlertEvent"/> used by the plugin's
    /// event pipeline.
    ///
    /// The Kafka JSON alert format differs from the REST /latest_transients
    /// response: one event object per Kafka record (no "voevents" wrapper),
    /// numeric fields may arrive as JSON numbers or strings, and the record
    /// carries metadata headers (dedupe_key, event_id, event_version,
    /// update_type, important, changed_fields). This adapter is the single
    /// place that knows about both shapes.
    ///
    /// Malformed records never throw: TryAdapt returns false with a reason so
    /// the consumer loop can log and skip them.
    /// </summary>
    public static class KafkaAlertAdapter {

        /// <summary>Header names documented at https://astro-colibri.science/brokerdoc.</summary>
        public const string HeaderDedupeKey = "dedupe_key";
        public const string HeaderEventId = "event_id";
        public const string HeaderEventVersion = "event_version";
        public const string HeaderUpdateType = "update_type";
        public const string HeaderImportant = "important";
        public const string HeaderChangedFields = "changed_fields";

        private static readonly string[] TimeFormats = new string[] {
            "yyyy-MM-dd'T'HH:mm:ss.FFF'Z'",
            "yyyy-MM-dd'T'HH:mm:ss'Z'",
            "yyyy-MM-dd'T'HH:mm:ss.FFF",
            "yyyy-MM-dd'T'HH:mm:ss",
            "yyyy-MM-dd HH:mm:ss.FFF",
            "yyyy-MM-dd HH:mm:ss"
        };

        /// <summary>
        /// Adapts one Kafka record. Returns true and fills <paramref name="ev"/>
        /// on success; returns false and fills <paramref name="error"/> with a
        /// human readable reason on malformed input.
        /// </summary>
        public static bool TryAdapt(KafkaAlertMessage msg, out KafkaAlertEvent ev, out string error) {
            ev = null;
            error = null;

            if (msg == null) {
                error = "Message is null.";
                return false;
            }

            if (string.IsNullOrWhiteSpace(msg.Payload)) {
                error = $"Empty payload on {msg.Describe()}.";
                return false;
            }

            string trimmed = msg.Payload.TrimStart();
            if (trimmed.StartsWith("<", StringComparison.Ordinal)) {
                // VOEvent topics deliver XML; out of scope (passthrough only).
                error = "VOEvent XML payload received; only JSON alert topics are adapted.";
                return false;
            }

            JObject root;
            try {
                root = JObject.Parse(msg.Payload);
            } catch (Exception ex) {
                error = $"Payload is not valid JSON ({ex.Message}).";
                return false;
            }

            // Some brokers wrap the event; tolerate both shapes.
            JToken eventToken = root;
            JToken data = root["data"];
            if (data != null && data.Type != JTokenType.Null)
                eventToken = data;

            string triggerId = GetString(eventToken, "trigger_id");
            if (string.IsNullOrWhiteSpace(triggerId)) {
                error = "Payload has no trigger_id.";
                return false;
            }

            if (!TryGetDouble(eventToken, "ra", out double ra) ||
                !TryGetDouble(eventToken, "dec", out double dec)) {
                error = $"Payload for trigger_id={triggerId} has no usable ra/dec.";
                return false;
            }

            if (!double.IsFinite(ra) || !double.IsFinite(dec)) {
                error = $"Payload for trigger_id={triggerId} has non-finite ra/dec.";
                return false;
            }

            KafkaAlertEvent result = new KafkaAlertEvent {
                TriggerId = triggerId.Trim(),
                SourceName = GetString(eventToken, "source_name") ?? "",
                Ra = ra,
                Dec = dec,
                Classification = GetString(eventToken, "classification") ?? "",
                Type = GetString(eventToken, "type") ?? "",
                AlertType = GetString(eventToken, "alert_type") ?? "",
                Time = GetString(eventToken, "time") ?? "",
                Url = GetString(eventToken, "url") ?? "",
                EventUrl = GetString(eventToken, "event_url") ?? "",
                TransientFlux = NormalizeFlux(GetString(eventToken, "transient_flux")),
                TransientFluxUnits = GetString(eventToken, "transient_flux_units") ?? "",
                Err = NormalizeErr(GetString(eventToken, "err")),
                Observatory = GetString(eventToken, "observatory") ?? "",
                Topic = msg.Topic ?? "",
                RawJson = msg.Payload
            };

            result.TimeUtc = ParseTime(result.Time);

            // Record headers (metadata that the REST path does not have).
            result.EventId = msg.GetHeader(HeaderEventId) ?? "";
            result.EventVersion = msg.GetHeader(HeaderEventVersion) ?? "";
            result.UpdateType = msg.GetHeader(HeaderUpdateType) ?? "";
            result.ChangedFields = msg.GetHeader(HeaderChangedFields) ?? "";
            result.Important = ParseImportant(msg.GetHeader(HeaderImportant));
            result.DedupeKey = ResolveDedupeKey(msg, result);

            ev = result;
            return true;
        }

        /// <summary>
        /// Resolves the deduplication key for a record. The broker guarantees
        /// the dedupe_key header on alert topics; we fall back to event_id and
        /// finally to trigger_id + timestamp so that dedupe still works (best
        /// effort) if headers are missing.
        /// </summary>
        public static string ResolveDedupeKey(KafkaAlertMessage msg, KafkaAlertEvent ev) {
            string dedupe = msg.GetHeader(HeaderDedupeKey);
            if (!string.IsNullOrWhiteSpace(dedupe))
                return dedupe.Trim();

            if (!string.IsNullOrWhiteSpace(ev.EventId))
                return ev.EventId.Trim();

            string fallback = ev.TriggerId + "|" + ev.Time + "|" + ev.UpdateType;
            return fallback;
        }

        /// <summary>
        /// Reads a string property tolerating JSON strings, numbers and nulls.
        /// </summary>
        private static string GetString(JToken token, string property) {
            JToken value = token[property];
            if (value == null || value.Type == JTokenType.Null)
                return null;
            if (value.Type == JTokenType.String)
                return ((string)value).Trim();
            if (value.Type == JTokenType.Date)
            {
                // Newtonsoft auto-converts ISO-8601 strings (e.g. the alert's
                // "time" field) to Date tokens. Re-serialize to the ISO form
                // ParseTime / the REST pipeline expect.
                DateTime dt = ((DateTime)value);
                return dt.ToString("yyyy-MM-dd'T'HH:mm:ss.FFF", CultureInfo.InvariantCulture);
            }
            if (value.Type == JTokenType.Integer) {
                // JToken.ToString() formats numbers with the CURRENT culture
                // (e.g. "0,0005" on an fr-FR machine), which would corrupt the
                // string contract of this pipeline (NormalizeErr matches the
                // "-1.0"/"-1" sentinels with an invariant decimal point).
                // Format with the invariant culture; cast to long (not double)
                // so large integers such as trigger ids keep full precision.
                return ((long)value).ToString(CultureInfo.InvariantCulture);
            }
            if (value.Type == JTokenType.Float) {
                // Invariant culture for the same reason as above. The default
                // double formatting yields the shortest faithful representation
                // (0.0005 -> "0.0005", 1.5 -> "1.5").
                return ((double)value).ToString(CultureInfo.InvariantCulture);
            }
            if (value.Type == JTokenType.Boolean)
                return value.ToString().ToLowerInvariant();
            return null;
        }

        /// <summary>
        /// Reads a numeric property tolerating JSON numbers and numeric strings.
        /// </summary>
        private static bool TryGetDouble(JToken token, string property, out double value) {
            value = 0.0;
            JToken v = token[property];
            if (v == null)
                return false;
            if (v.Type == JTokenType.Float || v.Type == JTokenType.Integer) {
                value = v.Value<double?>() ?? 0.0;
                return true;
            }
            if (v.Type == JTokenType.String) {
                string s = ((string)v).Trim();
                if (s.Length == 0)
                    return false;
                return double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out value);
            }
            return false;
        }

        /// <summary>
        /// The broker uses the literal string "None" for absent flux values.
        /// </summary>
        private static string NormalizeFlux(string flux) {
            if (flux == null)
                return "";
            if (flux.Equals("None", StringComparison.OrdinalIgnoreCase) ||
                flux.Equals("null", StringComparison.OrdinalIgnoreCase))
                return "";
            return flux;
        }

        /// <summary>
        /// Normalizes the position error radius. The REST path treats "None"
        /// and "-1.0" as "no error radius"; keep the same semantics.
        /// </summary>
        private static string NormalizeErr(string err) {
            if (err == null)
                return "";
            if (err.Equals("None", StringComparison.OrdinalIgnoreCase) ||
                err.Equals("-1.0", StringComparison.OrdinalIgnoreCase) ||
                err.Equals("-1", StringComparison.OrdinalIgnoreCase))
                return "";
            return err;
        }

        /// <summary>
        /// Parses the "important" header ("true"/"false", case insensitive).
        /// </summary>
        private static bool ParseImportant(string value) {
            if (string.IsNullOrWhiteSpace(value))
                return false;
            return value.Trim().Equals("true", StringComparison.OrdinalIgnoreCase) ||
                   value.Trim().Equals("1", StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Parses alert timestamps in the formats used by Astro-COLIBRI.
        /// </summary>
        private static DateTime? ParseTime(string time) {
            if (string.IsNullOrWhiteSpace(time))
                return null;

            DateTime parsed;
            if (DateTime.TryParseExact(time.Trim(), TimeFormats, CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out parsed))
                return parsed;

            if (DateTime.TryParse(time.Trim(), CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out parsed))
                return parsed;

            return null;
        }
    }
}