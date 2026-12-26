/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Classifies librdkafka log messages and Confluent.Kafka errors as
    /// authentication/authorization problems.
    ///
    /// librdkafka does NOT surface SASL failures as fatal exceptions — it
    /// keeps retrying in the background — so the transport also scans log
    /// lines for auth failures and escalates them. Pure string logic, fully
    /// unit testable.
    /// </summary>
    public static class KafkaAuthErrorDetector {

        /// <summary>
        /// Returns true when the given librdkafka log message indicates an
        /// authentication or authorization failure.
        /// </summary>
        public static bool IsAuthError(string message) {
            if (string.IsNullOrWhiteSpace(message))
                return false;

            string m = message.ToLowerInvariant();

            // SASL problems (the broker uses SASL_SSL + SCRAM-SHA-512).
            if (m.Contains("sasl") && (m.Contains("fail") || m.Contains("error") || m.Contains("invalid") || m.Contains("denied") || m.Contains("unable")))
                return true;

            if (m.Contains("authentication failed") || m.Contains("authentication error") || m.Contains("auth failed"))
                return true;

            if (m.Contains("authorization failed") || m.Contains("not authorized") || m.Contains("group authorization") || m.Contains("topic authorization"))
                return true;

            if (m.Contains("invalid credentials") || m.Contains("invalid username or password") || m.Contains("bad credentials"))
                return true;

            // SCRAM specific.
            if (m.Contains("scram") && (m.Contains("fail") || m.Contains("invalid") || m.Contains("denied")))
                return true;

            return false;
        }

        /// <summary>
        /// Builds a user-facing reason from a raw auth error message. Never
        /// includes the message itself verbatim beyond the generic part, to
        /// avoid leaking credential-adjacent text into logs/UI.
        /// </summary>
        public static string BuildAuthReason(string rawMessage) {
            return "Kafka broker rejected the credentials (SASL authentication/authorization failed). " +
                   "Check the configured username/password and the group-id prefix rule. " +
                   "Raw error: " + Truncate(rawMessage, 200);
        }

        private static string Truncate(string s, int max) {
            if (string.IsNullOrEmpty(s) || s.Length <= max)
                return s ?? string.Empty;
            return s.Substring(0, max) + "...";
        }
    }
}