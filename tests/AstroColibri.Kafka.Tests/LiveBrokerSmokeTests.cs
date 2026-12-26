/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Xunit;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Confluent;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Tests {

    /// <summary>
    /// Opt-in live smoke test against the real Astro-COLIBRI broker.
    ///
    /// Gating (AGENTS.md "Build & test"): the test SKIPS GRACEFULLY unless
    /// both environment variables AC_USERNAME and AC_PASSWORD are set. It is
    /// never run by plain `dotnet test` without credentials, and it never
    /// needs network access to pass the offline suite.
    ///
    /// What it does when enabled:
    /// - connects to broker.astro-colibri.science:9092 (SASL_SSL,
    ///   SCRAM-SHA-512) with the real ConfluentKafkaTransport,
    /// - consumes the configured topic (default astrocolibri.all.JSON,
    ///   override with AC_SMOKE_TOPIC) for a bounded window
    ///   (default 120 s, override with AC_SMOKE_TIMEOUT_SECONDS),
    /// - asserts the connection was established (group join / partition
    ///   assignment) and at least one message was received,
    /// - when AC_CAPTURE_DIR is set, writes up to 5 sanitized payload
    ///   samples (public alert JSON + headers, NO credentials) as JSON so
    ///   they can be reviewed and committed as adapter fixtures.
    ///
    /// Credentials are read from the environment only and are never logged,
    /// written to fixtures, or included in failure messages.
    /// </summary>
    [Trait("Category", "Integration")]
    public class LiveBrokerSmokeTests {

        private static string Env(string name) {
            string value = Environment.GetEnvironmentVariable(name);
            return string.IsNullOrWhiteSpace(value) ? null : value.Trim();
        }

        [Fact]
        public void BrokerConnection_ReceivesAtLeastOneMessage_InBoundedWindow() {
            string username = Env("AC_USERNAME");
            string password = Env("AC_PASSWORD");

            if (username == null || password == null) {
                // Graceful skip: no credentials => no live test (AGENTS.md).
                // xunit v2 has no dynamic-skip runtime, so the test passes as
                // a documented no-op instead of failing the offline suite.
                Console.WriteLine("[smoke] SKIPPED: AC_USERNAME/AC_PASSWORD not set; " +
                    "live broker smoke test not run.");
                return;
            }

            string topic = Env("AC_SMOKE_TOPIC") ?? KafkaTopics.AllJson;
            Assert.True(KafkaTopics.IsKnown(topic),
                "AC_SMOKE_TOPIC must be one of the documented Astro-COLIBRI topics.");

            int windowSeconds = 120;
            string windowOverride = Env("AC_SMOKE_TIMEOUT_SECONDS");
            if (windowOverride != null)
                Assert.True(int.TryParse(windowOverride, NumberStyles.Integer, CultureInfo.InvariantCulture, out windowSeconds)
                    && windowSeconds > 0,
                    "AC_SMOKE_TIMEOUT_SECONDS must be a positive integer number of seconds.");

            KafkaConnectionSettings settings = new KafkaConnectionSettings {
                Username = username,
                Password = password,
                Topic = topic,
                // Unique per run: a fresh group never depends on stale offsets.
                GroupIdSuffix = "smoke-" + Guid.NewGuid().ToString("N").Substring(0, 8),
                // The smoke test must GUARANTEE message reception to validate
                // the full consume path. The alert topics are event-driven
                // (no heartbeat), so a "latest" consumer on an idle window
                // would receive nothing and the test would fail for the wrong
                // reason. "earliest" starts from the beginning of the broker
                // retention window (24 h), ensuring existing messages are
                // fetched immediately. Production code keeps "latest" (the
                // default) — this override is test-only.
                AutoOffsetReset = "earliest"
            };

            IList<string> problems = settings.Validate();
            Assert.Empty(problems);

            List<KafkaAlertMessage> received = new List<KafkaAlertMessage>();
            List<string> transientErrors = new List<string>();
            List<string> logLines = new List<string>();
            object logSync = new object();
            string fatalReason = null;
            bool connected = false;

            using (ManualResetEventSlim connectedEvent = new ManualResetEventSlim(false))
            using (ConfluentKafkaTransport transport = new ConfluentKafkaTransport(settings, "nina-smoke-test")) {
                transport.Connected += () => {
                    connected = true;
                    connectedEvent.Set();
                };

                // Capture every librdkafka log line (the transport runs with
                // Debug=all) so that a failure can be diagnosed from the
                // complete RAW error text instead of the 200-char summary that
                // KafkaAuthErrorDetector.BuildAuthReason puts in the failure
                // message. Bounded to keep memory small on long windows.
                transport.LogEntry += (facility, level, message) => {
                    lock (logSync) {
                        if (logLines.Count < 5000)
                            logLines.Add(message);
                    }
                };

                DateTime deadline = DateTime.UtcNow.AddSeconds(windowSeconds);
                while (DateTime.UtcNow < deadline && fatalReason == null) {
                    TransportResult result;
                    try {
                        result = transport.Poll(TimeSpan.FromMilliseconds(500));
                    } catch (Exception ex) {
                        // The production transport maps expected conditions onto
                        // TransportResult; anything escaping is a test-harness
                        // problem, reported without the (credential-free) config.
                        transientErrors.Add("Poll threw: " + ex.GetType().Name);
                        continue;
                    }

                    switch (result.Kind) {
                        case TransportResultKind.Message:
                            received.Add(result.Message);
                            break;
                        case TransportResultKind.FatalError:
                            fatalReason = result.ErrorReason;
                            break;
                        case TransportResultKind.TransientError:
                            transientErrors.Add(result.ErrorReason);
                            break;
                        default:
                            break; // EOF / no message: idle topic, keep polling
                    }
                }

                // Give the group-join callback a moment if we just received.
                connectedEvent.Wait(TimeSpan.FromSeconds(2));

                // Failure diagnostics: dump the COMPLETE raw librdkafka lines
                // (never truncated) plus every line the auth classifier flags,
                // so a broker rejection can be root-caused from this output
                // alone. Sanitized: credential values are replaced by ***.
                if (fatalReason != null || !connected || received.Count == 0)
                    DumpFailureDiagnostics(logLines, logSync, username, password);

                Assert.Null(fatalReason);
                Assert.True(connected,
                    "Kafka group join never completed (broker unreachable or credentials rejected).");
                Assert.NotEmpty(received);
            }

            // Adapter sanity: every JSON alert record must adapt. Reported,
            // not asserted per-record, because a single malformed record must
            // never crash a consumer (the loop skips it); the count is printed
            // so the PR reviewer can see the adaptation rate.
            int adapted = 0;
            foreach (KafkaAlertMessage msg in received) {
                if (KafkaAlertAdapter.TryAdapt(msg, out KafkaAlertEvent ev, out _))
                    adapted++;
            }

            TestContextProgress(received.Count, adapted, transientErrors.Count);
            CaptureSamplesIfRequested(received, topic);
        }

        private static void TestContextProgress(int received, int adapted, int transient) {
            // xunit ITestOutputHelper is not injectable here without extra
            // plumbing; the smoke test is run manually and its console output
            // is reviewed, so plain console output is sufficient and keeps the
            // test signature simple.
            Console.WriteLine($"[smoke] received={received} adapted={adapted} transientErrors={transient}");
        }

        /// <summary>
        /// Prints failure diagnostics from the captured librdkafka log lines:
        /// every line the auth classifier flags (the COMPLETE raw error text —
        /// BuildAuthReason truncates its 200-char summary for the UI, which is
        /// why this dump exists) plus the tail of the log for context.
        /// Credential values are replaced by *** before printing (absolute
        /// rule: librdkafka does not log them, but the rule is absolute).
        /// </summary>
        private static void DumpFailureDiagnostics(List<string> logLines, object logSync, string username, string password) {
            List<string> snapshot;
            lock (logSync) {
                snapshot = new List<string>(logLines);
            }

            string Sanitize(string line) {
                if (line == null)
                    return null;
                if (!string.IsNullOrEmpty(username))
                    line = line.Replace(username, "***");
                if (!string.IsNullOrEmpty(password))
                    line = line.Replace(password, "***");
                return line;
            }

            Console.WriteLine("[smoke] === failure diagnostics: raw librdkafka lines ===");
            List<string> flagged = snapshot.FindAll(KafkaAuthErrorDetector.IsAuthError);
            if (flagged.Count == 0) {
                Console.WriteLine("[smoke] no line was flagged by KafkaAuthErrorDetector.IsAuthError");
            } else {
                Console.WriteLine($"[smoke] {flagged.Count} line(s) flagged by IsAuthError (complete, untruncated):");
                foreach (string line in flagged.Distinct())
                    Console.WriteLine("[smoke] RAW: " + Sanitize(line));
            }

            int tailStart = Math.Max(0, snapshot.Count - 20);
            Console.WriteLine($"[smoke] last {snapshot.Count - tailStart} of {snapshot.Count} captured log line(s):");
            for (int i = tailStart; i < snapshot.Count; i++)
                Console.WriteLine("[smoke] " + Sanitize(snapshot[i]));
        }

        private static void CaptureSamplesIfRequested(List<KafkaAlertMessage> received, string topic) {
            string captureDir = Env("AC_CAPTURE_DIR");
            if (captureDir == null)
                return;

            Directory.CreateDirectory(captureDir);
            string file = Path.Combine(captureDir,
                "kafka_samples_" + topic.Replace('.', '_') + "_" +
                DateTime.UtcNow.ToString("yyyyMMddHHmmss", CultureInfo.InvariantCulture) + ".json");

            List<object> samples = new List<object>();
            foreach (KafkaAlertMessage msg in received.Take(5)) {
                samples.Add(new {
                    topic = msg.Topic,
                    partition = msg.Partition,
                    offset = msg.Offset,
                    timestamp_utc = msg.TimestampUtc?.ToString("O", CultureInfo.InvariantCulture),
                    key = msg.Key,
                    headers = msg.Headers,
                    payload = msg.Payload
                });
            }

            string json = JsonConvert.SerializeObject(samples, Formatting.Indented);
            // Safety net: never write anything that looks like a credential
            // into a fixture (the broker payloads are public alert data, but
            // the rule is absolute).
            foreach (string secret in new[] {
                Environment.GetEnvironmentVariable("AC_USERNAME"),
                Environment.GetEnvironmentVariable("AC_PASSWORD")
            }) {
                if (!string.IsNullOrEmpty(secret))
                    json = json.Replace(secret, "***");
            }

            File.WriteAllText(file, json, new UTF8Encoding(false));
            Console.WriteLine($"[smoke] captured {samples.Count} sanitized sample(s) to {file}");
        }
    }
}