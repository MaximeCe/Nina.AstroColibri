/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using Xunit;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Tests {

    /// <summary>
    /// Adapter mapping tests against payload fixtures (see Fixtures/README.md
    /// for provenance). No network, no broker.
    /// </summary>
    public class KafkaAlertAdapterTests {

        private static string FixturePath(string name) {
            return Path.Combine(AppContext.BaseDirectory, "Fixtures", name);
        }

        private static string ReadFixture(string name) {
            return File.ReadAllText(FixturePath(name));
        }

        private static KafkaAlertMessage MakeMessage(string payload, Dictionary<string, string> headers = null,
                string topic = KafkaTopics.AllJson) {
            KafkaAlertMessage msg = new KafkaAlertMessage {
                Topic = topic,
                Partition = 0,
                Offset = 42,
                TimestampUtc = new DateTime(2026, 12, 26, 12, 0, 0, DateTimeKind.Utc),
                Payload = payload
            };
            if (headers != null) {
                foreach (KeyValuePair<string, string> kv in headers)
                    msg.Headers[kv.Key] = kv.Value;
            }
            return msg;
        }

        private static Dictionary<string, string> StandardHeaders(string dedupeKey = "1306404_6|new") {
            return new Dictionary<string, string> {
                { "dedupe_key", dedupeKey },
                { "event_id", "evt-1306404-6" },
                { "event_version", "6" },
                { "update_type", "new" },
                { "important", "true" },
                { "changed_fields", "" }
            };
        }

        [Fact]
        public void Adapt_RealGrbEvent_MapsAllFields() {
            KafkaAlertMessage msg = MakeMessage(ReadFixture("kafka_alert_grb.json"), StandardHeaders());

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out string error));
            Assert.Null(error);

            Assert.Equal("1306404", ev.TriggerId);
            Assert.Equal("Invisible Target", ev.SourceName);
            Assert.Equal(217.5001, ev.Ra, 6);
            Assert.Equal(-35.0249, ev.Dec, 6);
            Assert.Equal("grb", ev.Type);
            Assert.Equal("XRT_Pos", ev.AlertType);
            Assert.Equal("swift", ev.Observatory);
            Assert.Equal("https://gcn.nasa.gov/circulars/40228", ev.Url);
            Assert.Equal(KafkaTopics.AllJson, ev.Topic);

            // The broker uses the literal string "None" for absent flux.
            Assert.Equal("", ev.TransientFlux);
            Assert.Equal("", ev.TransientFluxUnits);

            // err arrives as a JSON number; the pipeline expects a string.
            Assert.Equal("0.0005", ev.Err);

            // "2025-04-24T06:56:47.00" parses to UTC (Newtonsoft delivers it
            // as a Date token; the adapter re-serializes it).
            Assert.NotNull(ev.TimeUtc);
            Assert.Equal(new DateTime(2025, 4, 24, 6, 56, 47, DateTimeKind.Utc), ev.TimeUtc.Value);

            // Raw payload is kept for debugging.
            Assert.Contains("1306404", ev.RawJson);
        }

        [Fact]
        public void Adapt_RealGrbEvent_MapsRecordHeaders() {
            KafkaAlertMessage msg = MakeMessage(ReadFixture("kafka_alert_grb.json"), StandardHeaders());

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));

            Assert.Equal("evt-1306404-6", ev.EventId);
            Assert.Equal("6", ev.EventVersion);
            Assert.Equal("new", ev.UpdateType);
            Assert.True(ev.Important);
            Assert.Equal("1306404_6|new", ev.DedupeKey);
        }

        [Fact]
        public void Adapt_SparseEvent_MissingOptionalsBecomeEmpty() {
            KafkaAlertMessage msg = MakeMessage(ReadFixture("kafka_alert_sparse.json"), StandardHeaders());

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));

            Assert.Equal("1306404", ev.TriggerId);
            Assert.Equal("", ev.Classification);
            Assert.Equal("", ev.EventUrl);
            Assert.Equal("", ev.ChangedFields);
        }

        [Fact]
        public void Adapt_MinimalEvent_StillProducesUsableAlert() {
            KafkaAlertMessage msg = MakeMessage(ReadFixture("kafka_alert_minimal.json"));

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));

            Assert.Equal("3000001", ev.TriggerId);
            Assert.Equal(10.125, ev.Ra, 6);
            Assert.Equal(-41.25, ev.Dec, 6);
            Assert.Equal("grb", ev.Type);
            Assert.Equal("", ev.SourceName);
            Assert.Equal("", ev.Time);
            Assert.Null(ev.TimeUtc);

            // No headers at all: dedupe falls back to trigger|time|update_type.
            Assert.Equal("3000001||", ev.DedupeKey);
            Assert.False(ev.Important);
        }

        [Fact]
        public void Adapt_MalformedJson_ReturnsFalseWithoutThrowing() {
            KafkaAlertMessage msg = MakeMessage(ReadFixture("kafka_alert_malformed.json"));

            Assert.False(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out string error));
            Assert.Null(ev);
            Assert.Contains("not valid JSON", error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Adapt_NullMessage_ReturnsFalse() {
            Assert.False(KafkaAlertAdapter.TryAdapt(null, out _, out string error));
            Assert.Contains("null", error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Adapt_EmptyPayload_ReturnsFalse() {
            KafkaAlertMessage msg = MakeMessage("   ");
            Assert.False(KafkaAlertAdapter.TryAdapt(msg, out _, out string error));
            Assert.Contains("Empty payload", error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Adapt_VoEventXml_ReturnsFalseWithExplanation() {
            KafkaAlertMessage msg = MakeMessage("<xml>voevent</xml>");
            Assert.False(KafkaAlertAdapter.TryAdapt(msg, out _, out string error));
            Assert.Contains("VOEvent", error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Adapt_MissingTriggerId_ReturnsFalse() {
            KafkaAlertMessage msg = MakeMessage("{\"ra\": 10.0, \"dec\": 20.0}");
            Assert.False(KafkaAlertAdapter.TryAdapt(msg, out _, out string error));
            Assert.Contains("trigger_id", error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Adapt_MissingCoordinates_ReturnsFalse() {
            KafkaAlertMessage msg = MakeMessage("{\"trigger_id\": \"1\"}");
            Assert.False(KafkaAlertAdapter.TryAdapt(msg, out _, out string error));
            Assert.Contains("ra/dec", error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Adapt_NumericStrings_ParseAsNumbers() {
            // Numeric fields may arrive as strings; the adapter must cope.
            KafkaAlertMessage msg = MakeMessage(
                "{\"trigger_id\": \"7\", \"ra\": \"123.5\", \"dec\": \"-45.25\", \"err\": \"0.01\"}");

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));
            Assert.Equal(123.5, ev.Ra, 6);
            Assert.Equal(-45.25, ev.Dec, 6);
            Assert.Equal("0.01", ev.Err);
        }

        [Fact]
        public void Adapt_DataWrapper_IsUnwrapped() {
            // Some brokers wrap the event; tolerate both shapes.
            KafkaAlertMessage msg = MakeMessage(
                "{\"data\": {\"trigger_id\": \"9\", \"ra\": 1.0, \"dec\": 2.0}}");

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));
            Assert.Equal("9", ev.TriggerId);
        }

        [Fact]
        public void Adapt_ErrSentinels_NormalizeToEmpty() {
            foreach (string sentinel in new[] { "\"None\"", "\"-1.0\"", "\"-1\"" }) {
                KafkaAlertMessage msg = MakeMessage(
                    "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0, \"err\": " + sentinel + "}");

                Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));
                Assert.Equal("", ev.Err);
            }
        }

        [Fact]
        public void Adapt_NumericFlux_ConvertsToString() {
            KafkaAlertMessage msg = MakeMessage(
                "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0, \"transient_flux\": 1.5, \"transient_flux_units\": \"mCrab\"}");

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));
            Assert.Equal("1.5", ev.TransientFlux);
            Assert.Equal("mCrab", ev.TransientFluxUnits);
        }

        [Fact]
        public void Adapt_ImportantHeader_IsCaseInsensitive() {
            Dictionary<string, string> headers = new Dictionary<string, string> { { "important", "TRUE" } };
            KafkaAlertMessage msg = MakeMessage(
                "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0}", headers);

            Assert.True(KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _));
            Assert.True(ev.Important);
        }

        [Fact]
        public void Adapt_FrenchCulture_ProducesInvariantNumbers() {
            // Culture regression (review fix): JToken.ToString() formats
            // numbers with the CURRENT culture, so on an fr-FR machine the
            // adapter used to produce "0,0005" instead of "0.0005" (and
            // "1,5" instead of "1.5"), silently breaking NormalizeErr's
            // "-1.0"/"-1" sentinel matching. The adapter must format every
            // number with the invariant culture regardless of the ambient
            // culture.
            CultureInfo previous = CultureInfo.CurrentCulture;
            try {
                CultureInfo.CurrentCulture = new CultureInfo("fr-FR");

                // The real GRB fixture carries "err": 0.0005 as a JSON number.
                KafkaAlertMessage grb = MakeMessage(ReadFixture("kafka_alert_grb.json"), StandardHeaders());
                Assert.True(KafkaAlertAdapter.TryAdapt(grb, out KafkaAlertEvent grbEv, out _));
                Assert.Equal("0.0005", grbEv.Err);

                // Float field: 1.5 must stay "1.5", never "1,5".
                KafkaAlertMessage flux = MakeMessage(
                    "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0, \"transient_flux\": 1.5}");
                Assert.True(KafkaAlertAdapter.TryAdapt(flux, out KafkaAlertEvent fluxEv, out _));
                Assert.Equal("1.5", fluxEv.TransientFlux);

                // Integer field: large integers must keep full precision (the
                // adapter casts to long, never through double) and use the
                // invariant decimal point. 2^53+1 is not representable as a
                // double, so a double round-trip would yield ...992.
                KafkaAlertMessage bigInt = MakeMessage(
                    "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0, \"err\": 9007199254740993}");
                Assert.True(KafkaAlertAdapter.TryAdapt(bigInt, out KafkaAlertEvent bigEv, out _));
                Assert.Equal("9007199254740993", bigEv.Err);

                // The "-1.0" sentinel must still normalize under fr-FR.
                KafkaAlertMessage sentinel = MakeMessage(
                    "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0, \"err\": -1.0}");
                Assert.True(KafkaAlertAdapter.TryAdapt(sentinel, out KafkaAlertEvent sentinelEv, out _));
                Assert.Equal("", sentinelEv.Err);
            } finally {
                CultureInfo.CurrentCulture = previous;
            }
        }

        [Fact]
        public void ResolveDedupeKey_PrefersDedupeHeader_ThenEventId_ThenFallback() {
            KafkaAlertMessage withDedupe = MakeMessage(
                "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0}",
                new Dictionary<string, string> { { "dedupe_key", "dk" }, { "event_id", "eid" } });
            KafkaAlertMessage withEventId = MakeMessage(
                "{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0}",
                new Dictionary<string, string> { { "event_id", "eid" } });
            KafkaAlertMessage bare = MakeMessage("{\"trigger_id\": \"1\", \"ra\": 0.0, \"dec\": 0.0}");

            Assert.True(KafkaAlertAdapter.TryAdapt(withDedupe, out KafkaAlertEvent ev1, out _));
            Assert.True(KafkaAlertAdapter.TryAdapt(withEventId, out KafkaAlertEvent ev2, out _));
            Assert.True(KafkaAlertAdapter.TryAdapt(bare, out KafkaAlertEvent ev3, out _));

            Assert.Equal("dk", ev1.DedupeKey);
            Assert.Equal("eid", ev2.DedupeKey);
            Assert.Equal("1||", ev3.DedupeKey);
        }
    }
}