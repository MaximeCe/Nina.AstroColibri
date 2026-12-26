/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Source of transient alerts used by the plugin.
    /// </summary>
    public enum KafkaAlertSource {
        /// <summary>
        /// Try the Kafka stream first; fall back to REST polling when Kafka
        /// cannot be used (missing credentials or connection failure).
        /// </summary>
        Auto,

        /// <summary>
        /// Consume the Astro-COLIBRI Kafka alert stream only.
        /// </summary>
        Kafka,

        /// <summary>
        /// Use the classic REST polling only (legacy behavior).
        /// </summary>
        Rest
    }

    /// <summary>
    /// Parsing helpers for <see cref="KafkaAlertSource"/>.
    /// </summary>
    public static class KafkaAlertSourceParser {

        /// <summary>
        /// The canonical alert source names in UI order (used by the options
        /// ComboBox and by tests).
        /// </summary>
        public static readonly System.Collections.Generic.IReadOnlyList<string> Names =
            new System.Collections.Generic.List<string> { "Auto", "Kafka", "Rest" };

        /// <summary>
        /// Parses a user supplied alert source string. Returns null when the
        /// value cannot be mapped onto <see cref="KafkaAlertSource"/>.
        /// </summary>
        public static KafkaAlertSource? TryParse(string value) {
            if (string.IsNullOrWhiteSpace(value))
                return null;

            string trimmed = value.Trim();
            if (trimmed.Equals("auto", StringComparison.OrdinalIgnoreCase))
                return KafkaAlertSource.Auto;
            if (trimmed.Equals("kafka", StringComparison.OrdinalIgnoreCase))
                return KafkaAlertSource.Kafka;
            if (trimmed.Equals("rest", StringComparison.OrdinalIgnoreCase) ||
                trimmed.Equals("api", StringComparison.OrdinalIgnoreCase))
                return KafkaAlertSource.Rest;

            return null;
        }

        /// <summary>
        /// Parses a user supplied alert source string, falling back to
        /// <paramref name="defaultValue"/> when the value is missing or unknown.
        /// </summary>
        public static KafkaAlertSource Parse(string value, KafkaAlertSource defaultValue) {
            return TryParse(value) ?? defaultValue;
        }
    }
}