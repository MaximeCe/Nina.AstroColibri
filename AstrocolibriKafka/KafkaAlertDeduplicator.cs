/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Deduplicates Kafka alerts on the record's dedupe_key header.
    ///
    /// The Astro-COLIBRI broker delivers at-least-once, so the same alert can
    /// arrive more than once (reconnects, rebalances, redeliveries). The first
    /// occurrence of a key is accepted, later ones are rejected.
    ///
    /// The seen-key set is bounded (FIFO eviction) so a long-running session
    /// cannot grow without limit. Thread safe: the consumer loop runs on a
    /// background thread while tests may poke it from the main thread.
    /// </summary>
    public class KafkaAlertDeduplicator {

        /// <summary>Default maximum number of keys kept.</summary>
        public const int DefaultMaxKeys = 10000;

        private readonly object syncRoot = new object();
        private readonly HashSet<string> seen = new HashSet<string>(StringComparer.Ordinal);
        private readonly Queue<string> insertionOrder = new Queue<string>();
        private readonly int maxKeys;

        private long acceptedCount;
        private long duplicateCount;

        public KafkaAlertDeduplicator() : this(DefaultMaxKeys) {
        }

        public KafkaAlertDeduplicator(int maxKeys) {
            if (maxKeys < 1)
                throw new ArgumentOutOfRangeException(nameof(maxKeys));
            this.maxKeys = maxKeys;
        }

        /// <summary>Number of keys currently retained.</summary>
        public int Count {
            get {
                lock (syncRoot) {
                    return seen.Count;
                }
            }
        }

        /// <summary>Number of alerts accepted (first occurrence).</summary>
        public long AcceptedCount {
            get {
                lock (syncRoot) {
                    return acceptedCount;
                }
            }
        }

        /// <summary>Number of alerts rejected as duplicates.</summary>
        public long DuplicateCount {
            get {
                lock (syncRoot) {
                    return duplicateCount;
                }
            }
        }

        /// <summary>
        /// Registers a dedupe key. Returns true when the key is new (the alert
        /// should be processed) and false when it was seen before (duplicate).
        /// Empty or null keys are always accepted (cannot dedupe what has no
        /// identity) but never mark anything as seen.
        /// </summary>
        public bool TryRegister(string dedupeKey) {
            if (string.IsNullOrWhiteSpace(dedupeKey))
                return true;

            lock (syncRoot) {
                if (seen.Contains(dedupeKey)) {
                    duplicateCount++;
                    return false;
                }

                seen.Add(dedupeKey);
                insertionOrder.Enqueue(dedupeKey);
                acceptedCount++;

                while (insertionOrder.Count > maxKeys) {
                    string oldest = insertionOrder.Dequeue();
                    seen.Remove(oldest);
                }

                return true;
            }
        }

        /// <summary>
        /// Clears all state (used when the consumer restarts).
        /// </summary>
        public void Reset() {
            lock (syncRoot) {
                seen.Clear();
                insertionOrder.Clear();
                acceptedCount = 0;
                duplicateCount = 0;
            }
        }
    }
}