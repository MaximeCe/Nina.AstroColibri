/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Threading.Tasks;
using Xunit;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Tests {

    /// <summary>
    /// Deduplication on the dedupe_key header (at-least-once delivery means
    /// duplicates are expected).
    /// </summary>
    public class KafkaAlertDeduplicatorTests {

        [Fact]
        public void FirstOccurrence_Accepted_SecondRejected() {
            KafkaAlertDeduplicator dedupe = new KafkaAlertDeduplicator();

            Assert.True(dedupe.TryRegister("key-1"));
            Assert.False(dedupe.TryRegister("key-1"));
            Assert.True(dedupe.TryRegister("key-2"));

            Assert.Equal(2, dedupe.AcceptedCount);
            Assert.Equal(1, dedupe.DuplicateCount);
            Assert.Equal(2, dedupe.Count);
        }

        [Fact]
        public void EmptyOrNullKey_AlwaysAccepted_NeverRegistered() {
            KafkaAlertDeduplicator dedupe = new KafkaAlertDeduplicator();

            Assert.True(dedupe.TryRegister(null));
            Assert.True(dedupe.TryRegister(""));
            Assert.True(dedupe.TryRegister("   "));
            Assert.Equal(0, dedupe.Count);
            Assert.Equal(0, dedupe.AcceptedCount);
        }

        [Fact]
        public void BoundedFifo_EvictsOldestKey() {
            KafkaAlertDeduplicator dedupe = new KafkaAlertDeduplicator(3);

            Assert.True(dedupe.TryRegister("a"));
            Assert.True(dedupe.TryRegister("b"));
            Assert.True(dedupe.TryRegister("c"));
            Assert.Equal(3, dedupe.Count);

            // "a" is the oldest; adding "d" evicts it.
            Assert.True(dedupe.TryRegister("d"));
            Assert.Equal(3, dedupe.Count);
            Assert.False(dedupe.TryRegister("b")); // b is still retained

            // Evicted key is accepted again (best-effort bounding).
            Assert.True(dedupe.TryRegister("a"));
        }

        [Fact]
        public void Reset_ClearsState() {
            KafkaAlertDeduplicator dedupe = new KafkaAlertDeduplicator();
            dedupe.TryRegister("key-1");
            dedupe.TryRegister("key-1");

            dedupe.Reset();

            Assert.Equal(0, dedupe.Count);
            Assert.Equal(0, dedupe.AcceptedCount);
            Assert.Equal(0, dedupe.DuplicateCount);
            Assert.True(dedupe.TryRegister("key-1"));
        }

        [Fact]
        public void InvalidMaxKeys_Throws() {
            Assert.Throws<ArgumentOutOfRangeException>(() => new KafkaAlertDeduplicator(0));
        }

        [Fact]
        public void ConcurrentSameKey_ExactlyOneAccepted() {
            KafkaAlertDeduplicator dedupe = new KafkaAlertDeduplicator();
            int accepted = 0;

            Parallel.For(0, 200, _ => {
                if (dedupe.TryRegister("same-key"))
                    System.Threading.Interlocked.Increment(ref accepted);
            });

            Assert.Equal(1, accepted);
            Assert.Equal(1, dedupe.AcceptedCount);
            Assert.Equal(199, dedupe.DuplicateCount);
        }
    }
}