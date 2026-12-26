/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using Xunit;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Tests {

    /// <summary>
    /// Alert-source option parsing (options UI values -> enum).
    /// </summary>
    public class KafkaAlertSourceParserTests {

        [Theory]
        [InlineData("Auto", KafkaAlertSource.Auto)]
        [InlineData("auto", KafkaAlertSource.Auto)]
        [InlineData(" AUTO ", KafkaAlertSource.Auto)]
        [InlineData("Kafka", KafkaAlertSource.Kafka)]
        [InlineData("kafka", KafkaAlertSource.Kafka)]
        [InlineData("Rest", KafkaAlertSource.Rest)]
        [InlineData("rest", KafkaAlertSource.Rest)]
        [InlineData("REST", KafkaAlertSource.Rest)]
        [InlineData("api", KafkaAlertSource.Rest)]
        public void TryParse_AcceptsKnownValues(string input, KafkaAlertSource expected) {
            KafkaAlertSource? parsed = KafkaAlertSourceParser.TryParse(input);
            Assert.NotNull(parsed);
            Assert.Equal(expected, parsed.Value);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("   ")]
        [InlineData("garbage")]
        [InlineData("0")]
        public void TryParse_RejectsUnknownValues(string input) {
            Assert.Null(KafkaAlertSourceParser.TryParse(input));
        }

        [Fact]
        public void Parse_FallsBackToDefault() {
            Assert.Equal(KafkaAlertSource.Auto, KafkaAlertSourceParser.Parse(null, KafkaAlertSource.Auto));
            Assert.Equal(KafkaAlertSource.Rest, KafkaAlertSourceParser.Parse("nonsense", KafkaAlertSource.Rest));
            Assert.Equal(KafkaAlertSource.Kafka, KafkaAlertSourceParser.Parse("Kafka", KafkaAlertSource.Auto));
        }

        [Fact]
        public void Names_MatchEnumForUiBinding() {
            // The options ComboBox binds to this list; order must match the enum.
            Assert.Equal(new[] { "Auto", "Kafka", "Rest" }, KafkaAlertSourceParser.Names);
        }
    }

    /// <summary>
    /// Topic constants vs. the broker documentation.
    /// </summary>
    public class KafkaTopicsTests {

        [Fact]
        public void Constants_MatchBrokerDoc() {
            Assert.Equal("astrocolibri.all.JSON", KafkaTopics.AllJson);
            Assert.Equal("astrocolibri.all.VOEvent", KafkaTopics.AllVOEvent);
            Assert.Equal("astrocolibri.important.JSON", KafkaTopics.ImportantJson);
            Assert.Equal("astrocolibri.important.VOEvent", KafkaTopics.ImportantVOEvent);
            Assert.Equal("astrocolibri.heartbeat", KafkaTopics.Heartbeat);
        }

        [Fact]
        public void DefaultTopic_IsAllJson() {
            Assert.Equal("astrocolibri.all.JSON", KafkaTopics.DefaultTopic);
        }

        [Fact]
        public void Selectable_ContainsAllFiveTopics() {
            Assert.Contains(KafkaTopics.AllJson, KafkaTopics.Selectable);
            Assert.Contains(KafkaTopics.AllVOEvent, KafkaTopics.Selectable);
            Assert.Contains(KafkaTopics.ImportantJson, KafkaTopics.Selectable);
            Assert.Contains(KafkaTopics.ImportantVOEvent, KafkaTopics.Selectable);
            Assert.Contains(KafkaTopics.Heartbeat, KafkaTopics.Selectable);
            Assert.Equal(5, KafkaTopics.Selectable.Count);
        }

        [Fact]
        public void IsJsonAlertTopic_OnlyJsonAlertTopics() {
            Assert.True(KafkaTopics.IsJsonAlertTopic(KafkaTopics.AllJson));
            Assert.True(KafkaTopics.IsJsonAlertTopic(KafkaTopics.ImportantJson));
            Assert.False(KafkaTopics.IsJsonAlertTopic(KafkaTopics.AllVOEvent));
            Assert.False(KafkaTopics.IsJsonAlertTopic(KafkaTopics.ImportantVOEvent));
            Assert.False(KafkaTopics.IsJsonAlertTopic(KafkaTopics.Heartbeat));
            Assert.False(KafkaTopics.IsJsonAlertTopic(null));
        }

        [Fact]
        public void IsKnown_RecognizesDocumentedTopics() {
            foreach (string topic in KafkaTopics.Selectable)
                Assert.True(KafkaTopics.IsKnown(topic));
            Assert.False(KafkaTopics.IsKnown("astrocolibri.other"));
            Assert.False(KafkaTopics.IsKnown(null));
        }
    }

    /// <summary>
    /// Connection settings: group-id ACL rule, validation, config map.
    /// </summary>
    public class KafkaConnectionSettingsTests {

        [Fact]
        public void ResolveGroupId_PrefixesUsername() {
            KafkaConnectionSettings settings = new KafkaConnectionSettings { Username = "alice", GroupIdSuffix = "nina" };
            Assert.Equal("alice.nina", settings.ResolveGroupId());
        }

        [Fact]
        public void ResolveGroupId_EmptySuffix_StillHasDot() {
            KafkaConnectionSettings settings = new KafkaConnectionSettings { Username = "alice", GroupIdSuffix = "" };
            Assert.Equal("alice.", settings.ResolveGroupId());
        }

        [Fact]
        public void HasCredentials_RequiresBoth() {
            Assert.False(new KafkaConnectionSettings().HasCredentials);
            Assert.False(new KafkaConnectionSettings { Username = "alice" }.HasCredentials);
            Assert.False(new KafkaConnectionSettings { Password = "secret" }.HasCredentials);
            Assert.True(new KafkaConnectionSettings { Username = "alice", Password = "secret" }.HasCredentials);
        }

        [Fact]
        public void Validate_RejectsMissingPieces() {
            IList<string> problems = new KafkaConnectionSettings { Password = "p" }.Validate();
            Assert.Contains(problems, p => p.Contains("username", StringComparison.OrdinalIgnoreCase));

            problems = new KafkaConnectionSettings { Username = "u" }.Validate();
            Assert.Contains(problems, p => p.Contains("password", StringComparison.OrdinalIgnoreCase));

            problems = new KafkaConnectionSettings { Username = "u", Password = "p", Topic = "" }.Validate();
            Assert.Contains(problems, p => p.Contains("topic is missing", StringComparison.OrdinalIgnoreCase));

            problems = new KafkaConnectionSettings { Username = "u", Password = "p", Topic = "nope" }.Validate();
            Assert.Contains(problems, p => p.Contains("Unknown Kafka topic", StringComparison.OrdinalIgnoreCase));

            Assert.Empty(new KafkaConnectionSettings { Username = "u", Password = "p" }.Validate());
        }

        [Fact]
        public void ToConsumerConfig_MeetsBrokerRequirements() {
            KafkaConnectionSettings settings = new KafkaConnectionSettings {
                Username = "alice",
                Password = "***",
                Topic = KafkaTopics.ImportantJson,
                GroupIdSuffix = "nina1"
            };

            System.Collections.Generic.IDictionary<string, string> config = settings.ToConsumerConfig();

            Assert.Equal("broker.astro-colibri.science:9092", config["bootstrap.servers"]);
            Assert.Equal("SASL_SSL", config["security.protocol"]);
            Assert.Equal("SCRAM-SHA-512", config["sasl.mechanism"]);
            Assert.Equal("alice", config["sasl.username"]);
            // The password reaches the broker config verbatim (it must); the
            // value here is an obviously fake test constant, not a secret.
            Assert.Equal(settings.Password, config["sasl.password"]);
            Assert.False(string.IsNullOrEmpty(config["sasl.password"]));
            // Broker ACL: group.id must begin with "<username>."
            Assert.StartsWith("alice.", config["group.id"]);
            // The topic is passed to Subscribe(), not to the client config.
            Assert.False(config.ContainsKey("topic"));
            // Auto-commit semantics: offsets are only committed when the
            // store is enabled too (enable.auto.offset.store=true).
            Assert.Equal("true", config["enable.auto.commit"]);
            Assert.Equal("true", config["enable.auto.offset.store"]);
        }

        [Fact]
        public void Describe_NeverLeaksCredentials() {
            KafkaConnectionSettings settings = new KafkaConnectionSettings {
                Username = "alice",
                Password = "supers…"
            };

            string description = settings.Describe();

            Assert.DoesNotContain("supers…", description);
            Assert.DoesNotContain(settings.Password, description);
            // Username and topic are not secrets and may appear.
            Assert.Contains("alice", description);
        }
    }

    /// <summary>
    /// librdkafka log-line auth-failure classification.
    /// </summary>
    public class KafkaAuthErrorDetectorTests {

        [Theory]
        [InlineData("SASL authentication failed: invalid credentials")]
        [InlineData("%5|SASL|FAIL| Invalid username or password")]
        [InlineData("sasl mechanism SCRAM-SHA-512 failed")]
        [InlineData("Authentication failed (authentication error)")]
        [InlineData("Authorization failed: group authorization denied")]
        [InlineData("Topic authorization failed")]
        [InlineData("Invalid credentials provided")]
        [InlineData("SCRAM client error: denied")]
        public void IsAuthError_RecognizesAuthFailures(string message) {
            Assert.True(KafkaAuthErrorDetector.IsAuthError(message));
        }

        [Theory]
        [InlineData("")]
        [InlineData(null)]
        [InlineData("   ")]
        [InlineData("%3|SD | broker.astro-colibri.science:9092 BOOTSTRAP connected")]
        [InlineData("CONNECT")]
        [InlineData("Partition assignment updated")]
        // Benign librdkafka lifecycle/fetch lines: the connection name contains
        // "sasl_ssl://" and the message body may contain "fail"/"error", but
        // these are NOT auth errors. StripConnectionPrefix removes the
        // connection name before keyword matching, so "sasl" no longer matches.
        // Regression: these false positives aborted a live smoke test with
        // "broker rejected the credentials" while auth had succeeded.
        [InlineData("[thrd:sasl_ssl://broker.astro-colibri.science:9092/bootstrap]: sasl_ssl://broker.astro-colibri.science:9092/bootstrap: Handle is terminating in state DOWN: 2 refcnts (0x7b60ecc85550), 0 toppar(s), 0 active toppar(s), 0 outbufs, 0 waitresps, 0 retrybufs: failed 0 request(s) in retry+outbuf")]
        [InlineData("[thrd:sasl_ssl://broker.astro-colibri.science:9092/bootstrap]: sasl_ssl://broker.astro-colibri.science:9092/bootstrap: Handle is terminating in state INIT: 1 refcnts (0x7b60ecc85550), 0 toppar(s), 0 active toppar(s), 0 outbufs, 0 waitresps, 0 retrybufs: failed 0 request(s) in retry+outbuf")]
        [InlineData("[thrd:main]: sasl_ssl://broker.astro-colibri.science:9092/bootstrap: Group \"alice.smoke-1\" FindCoordinator response error: _DESTROY_BROKER: Local: Broker handle destroyed without termination")]
        [InlineData("[thrd:main]: sasl_ssl://broker.astro-colibri.science:9092/bootstrap: FindCoordinatorRequest failed: Local: Broker handle destroyed without termination: explicit actions Retry")]
        [InlineData("[thrd:sasl_ssl://broker.astro-colibri.science:9092/1]: sasl_ssl://broker.astro-colibri.science:9092/1: Topic astrocolibri.all.JSON [0] MessageSet size 0, error \"Success\", MaxOffset 30671, LSO 30671, Ver 2/2")]
        [InlineData("[thrd:sasl_ssl://broker.astro-colibri.science:9092/1]: sasl_ssl://broker.astro-colibri.science:9092/1: astrocolibri.all.JSON [0]: Fetch failed at offset 30671 (leader epoch 8): _PARTITION_EOF")]
        public void IsAuthError_IgnoresNonAuthMessages(string message) {
            Assert.False(KafkaAuthErrorDetector.IsAuthError(message));
        }

        [Fact]
        public void BuildAuthReason_IsUserFacingAndTruncates() {
            string reason = KafkaAuthErrorDetector.BuildAuthReason(new string('x', 500));

            Assert.Contains("credentials", reason, StringComparison.OrdinalIgnoreCase);
            Assert.True(reason.Length < 400, "raw message must be truncated");
            Assert.EndsWith("...", reason);
        }
    }
}