/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Platform independent representation of a consumed Kafka record.
    /// The Confluent.Kafka specific types are mapped onto this DTO by the
    /// transport implementation so that all downstream logic (adapter,
    /// dedupe, dispatch) stays testable without the native Kafka library.
    /// </summary>
    public class KafkaAlertMessage {

        /// <summary>Topic the record was consumed from.</summary>
        public string Topic { get; set; } = "";

        /// <summary>Partition the record came from.</summary>
        public int Partition { get; set; }

        /// <summary>Offset of the record within the partition.</summary>
        public long Offset { get; set; }

        /// <summary>Broker timestamp of the record (UTC), if available.</summary>
        public DateTime? TimestampUtc { get; set; }

        /// <summary>Record key as UTF-8 string, if present.</summary>
        public string Key { get; set; }

        /// <summary>Record headers (e.g. dedupe_key, event_id, ...).</summary>
        public IDictionary<string, string> Headers { get; set; } = new Dictionary<string, string>();

        /// <summary>Record value as UTF-8 string (JSON alert or VOEvent XML).</summary>
        public string Payload { get; set; } = "";

        /// <summary>
        /// Returns the last value of the given header, or null when absent.
        /// </summary>
        public string GetHeader(string name) {
            if (Headers != null && Headers.TryGetValue(name, out string value))
                return value;
            return null;
        }

        /// <summary>
        /// Credential-free description suitable for logs.
        /// </summary>
        public string Describe() {
            return $"topic={Topic}, partition={Partition}, offset={Offset}, key={Key ?? "<none>"}";
        }

        public override string ToString() {
            return Describe();
        }
    }
}