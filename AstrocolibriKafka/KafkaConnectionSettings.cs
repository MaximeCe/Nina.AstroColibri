/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using System.Text;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Connection settings for the Astro-COLIBRI Kafka broker.
    /// Platform independent (no NINA / Windows dependencies) so it can be
    /// unit tested on any OS.
    /// </summary>
    public class KafkaConnectionSettings {

        /// <summary>Broker endpoint documented at https://astro-colibri.science/brokerdoc.</summary>
        public const string DefaultBootstrapServers = "broker.astro-colibri.science:9092";

        /// <summary>Security protocol required by the broker.</summary>
        public const string SecurityProtocolValue = "SASL_SSL";

        /// <summary>SASL mechanism required by the broker.</summary>
        public const string SaslMechanismValue = "SCRAM-SHA-512";

        /// <summary>Default consume position for a fresh consumer group.</summary>
        public const string DefaultAutoOffsetReset = "latest";

        /// <summary>
        /// Astro-COLIBRI user name. Doubles as the mandatory prefix of the
        /// consumer group id (broker ACL requirement).
        /// </summary>
        public string Username { get; set; } = "";

        /// <summary>
        /// Astro-COLIBRI password. Never log this value; use
        /// <see cref="HasCredentials"/> / <see cref="Describe"/> instead.
        /// </summary>
        public string Password { get; set; } = "";

        /// <summary>Topic to consume (one of <see cref="KafkaTopics"/>).</summary>
        public string Topic { get; set; } = KafkaTopics.DefaultTopic;

        /// <summary>
        /// Suffix appended to the username to form the consumer group id.
        /// A unique value per plugin session avoids stale group state.
        /// </summary>
        public string GroupIdSuffix { get; set; } = "";

        /// <summary>Bootstrap servers (broker host:port list).</summary>
        public string BootstrapServers { get; set; } = DefaultBootstrapServers;

        /// <summary>Where a fresh consumer group starts consuming.</summary>
        public string AutoOffsetReset { get; set; } = DefaultAutoOffsetReset;

        /// <summary>True when both username and password are non-empty.</summary>
        public bool HasCredentials {
            get {
                return !string.IsNullOrWhiteSpace(Username) &&
                       !string.IsNullOrWhiteSpace(Password);
            }
        }

        /// <summary>
        /// Resolves the consumer group id. The broker ACL requires the group
        /// id to start with "&lt;username&gt;.".
        /// </summary>
        public string ResolveGroupId() {
            string user = (Username ?? "").Trim();
            string suffix = (GroupIdSuffix ?? "").Trim();
            if (string.IsNullOrEmpty(suffix))
                return user + ".";
            return user + "." + suffix;
        }

        /// <summary>
        /// Validates the settings. Returns the list of problems; an empty list
        /// means the settings are usable.
        /// </summary>
        public IList<string> Validate() {
            List<string> problems = new List<string>();

            if (string.IsNullOrWhiteSpace(Username))
                problems.Add("Kafka username is missing.");
            if (string.IsNullOrWhiteSpace(Password))
                problems.Add("Kafka password is missing.");
            if (string.IsNullOrWhiteSpace(Topic))
                problems.Add("Kafka topic is missing.");
            else if (!KafkaTopics.IsKnown(Topic))
                problems.Add($"Unknown Kafka topic '{Topic}'.");
            if (string.IsNullOrWhiteSpace(BootstrapServers))
                problems.Add("Kafka bootstrap servers are missing.");

            return problems;
        }

        /// <summary>
        /// Builds the librdkafka/Confluent.Kafka configuration dictionary.
        /// The password is included here (it must reach the broker) but this
        /// dictionary must never be written to logs.
        /// </summary>
        public IDictionary<string, string> ToConsumerConfig() {
            Dictionary<string, string> config = new Dictionary<string, string> {
                { "bootstrap.servers", BootstrapServers },
                { "group.id", ResolveGroupId() },
                { "security.protocol", SecurityProtocolValue },
                { "sasl.mechanism", SaslMechanismValue },
                { "sasl.username", Username ?? "" },
                { "sasl.password", Password ?? "" },
                { "auto.offset.reset", string.IsNullOrWhiteSpace(AutoOffsetReset) ? DefaultAutoOffsetReset : AutoOffsetReset },
                { "enable.partition.eof", "true" },
                { "enable.auto.commit", "true" },
                { "enable.auto.offset.store", "true" }
            };
            return config;
        }

        /// <summary>
        /// Credential-free description suitable for logs and UI.
        /// </summary>
        public string Describe() {
            StringBuilder sb = new StringBuilder();
            sb.Append("broker=").Append(BootstrapServers);
            sb.Append(", topic=").Append(Topic);
            sb.Append(", group=").Append(ResolveGroupId());
            sb.Append(", user=").Append(string.IsNullOrWhiteSpace(Username) ? "<none>" : Username);
            sb.Append(", password=").Append(HasCredentials ? "***" : "<none>");
            return sb.ToString();
        }

        public override string ToString() {
            return Describe();
        }
    }
}