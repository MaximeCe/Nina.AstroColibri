/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// The Astro-COLIBRI Kafka topics relevant for the plugin.
    /// See https://astro-colibri.science/brokerdoc for details.
    /// </summary>
    public static class KafkaTopics {

        /// <summary>All JSON alerts (default topic).</summary>
        public const string AllJson = "astrocolibri.all.JSON";

        /// <summary>All VOEvent alerts (XML payload).</summary>
        public const string AllVOEvent = "astrocolibri.all.VOEvent";

        /// <summary>Important JSON alerts.</summary>
        public const string ImportantJson = "astrocolibri.important.JSON";

        /// <summary>Important VOEvent alerts (XML payload).</summary>
        public const string ImportantVOEvent = "astrocolibri.important.VOEvent";

        /// <summary>Broker heartbeat topic.</summary>
        public const string Heartbeat = "astrocolibri.heartbeat";

        /// <summary>The topic used when the user did not pick one.</summary>
        public const string DefaultTopic = AllJson;

        /// <summary>All selectable topics, in UI order.</summary>
        public static readonly IReadOnlyList<string> Selectable = new List<string> {
            AllJson,
            ImportantJson,
            AllVOEvent,
            ImportantVOEvent,
            Heartbeat
        };

        /// <summary>
        /// Returns true when the topic carries JSON alerts that the plugin can
        /// adapt into its event pipeline.
        /// </summary>
        public static bool IsJsonAlertTopic(string topic) {
            return topic == AllJson || topic == ImportantJson;
        }

        /// <summary>
        /// Returns true when the topic is one of the known Astro-COLIBRI topics.
        /// </summary>
        public static bool IsKnown(string topic) {
            foreach (string t in Selectable) {
                if (t == topic)
                    return true;
            }
            return false;
        }
    }
}