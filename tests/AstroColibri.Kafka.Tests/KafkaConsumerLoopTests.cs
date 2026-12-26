/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using Xunit;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Tests {

    /// <summary>
    /// Resilient consume-loop behaviour with an injected fake transport:
    /// dedupe, malformed-payload skip, transient-error survival, fatal
    /// reporting. No network, no native library.
    /// </summary>
    public class KafkaConsumerLoopTests {

        private const string ValidPayload =
            "{\"trigger_id\": \"42\", \"source_name\": \"Test Object\", \"ra\": 10.5, \"dec\": -20.25, " +
            "\"type\": \"grb\", \"alert_type\": \"XRT_Pos\", \"time\": \"2026-12-26T12:00:00\", " +
            "\"url\": \"https://example.org/alert/42\", \"err\": \"0.01\", \"observatory\": \"test\"}";

        private static Dictionary<string, string> Headers(string dedupeKey) {
            return new Dictionary<string, string> { { "dedupe_key", dedupeKey } };
        }

        [Fact]
        public void ValidMessage_DispatchedOnce() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.EnqueueMessage(ValidPayload, Headers("dk-1"));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            List<KafkaAlertEvent> received = new List<KafkaAlertEvent>();
            loop.AlertReceived += received.Add;

            int dispatched = loop.ProcessResult(transport.Poll(TimeSpan.Zero));

            Assert.Equal(1, dispatched);
            Assert.Single(received);
            Assert.Equal("42", received[0].TriggerId);
            Assert.Equal(1, loop.MessagesReceived);
            Assert.Equal(1, loop.AlertsDispatched);
            Assert.Equal(0, loop.DuplicatesSkipped);
            Assert.Equal(0, loop.MalformedSkipped);
        }

        [Fact]
        public void DuplicateDedupeKey_DispatchedOnce() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.EnqueueMessage(ValidPayload, Headers("dk-dup"));
            transport.EnqueueMessage(ValidPayload, Headers("dk-dup"));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            List<KafkaAlertEvent> received = new List<KafkaAlertEvent>();
            loop.AlertReceived += received.Add;

            loop.ProcessResult(transport.Poll(TimeSpan.Zero));
            loop.ProcessResult(transport.Poll(TimeSpan.Zero));

            Assert.Single(received);
            Assert.Equal(2, loop.MessagesReceived);
            Assert.Equal(1, loop.AlertsDispatched);
            Assert.Equal(1, loop.DuplicatesSkipped);
        }

        [Fact]
        public void MalformedPayload_Skipped_LoopKeepsProcessing() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.EnqueueMessage("{not valid json");
            transport.EnqueueMessage(ValidPayload, Headers("dk-ok"));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            List<string> malformed = new List<string>();
            List<KafkaAlertEvent> received = new List<KafkaAlertEvent>();
            loop.MalformedPayload += malformed.Add;
            loop.AlertReceived += received.Add;

            loop.ProcessResult(transport.Poll(TimeSpan.Zero));
            int second = loop.ProcessResult(transport.Poll(TimeSpan.Zero));

            Assert.Single(malformed);
            Assert.Single(received);
            Assert.Equal(1, second);
            Assert.Equal(1, loop.MalformedSkipped);
        }

        [Fact]
        public void TransientError_Reported_LoopSurvives() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.Enqueue(TransportResult.Transient("broker unreachable"));
            transport.Enqueue(TransportResult.Eof());
            transport.EnqueueMessage(ValidPayload, Headers("dk-after-transient"));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            List<string> transientErrors = new List<string>();
            List<KafkaAlertEvent> received = new List<KafkaAlertEvent>();
            loop.TransientErrorOccurred += transientErrors.Add;
            loop.AlertReceived += received.Add;

            loop.ProcessResult(transport.Poll(TimeSpan.Zero));
            loop.ProcessResult(transport.Poll(TimeSpan.Zero)); // EOF: silent
            loop.ProcessResult(transport.Poll(TimeSpan.Zero));

            Assert.Single(transientErrors);
            Assert.Contains("broker unreachable", transientErrors[0]);
            Assert.Single(received);
            Assert.Equal(1, loop.TransientErrorCount);
        }

        [Fact]
        public void FatalError_ReportedWithAuthFlag() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.Enqueue(TransportResult.Fatal("SASL authentication failed", true));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            List<(string reason, bool isAuth)> fatals = new List<(string, bool)>();
            loop.FatalErrorOccurred += (reason, isAuth) => fatals.Add((reason, isAuth));

            loop.ProcessResult(transport.Poll(TimeSpan.Zero));

            Assert.Single(fatals);
            Assert.Contains("SASL", fatals[0].reason);
            Assert.True(fatals[0].isAuth);
        }

        [Fact]
        public void EofAndEmpty_AreSilent() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.Enqueue(TransportResult.Eof());
            transport.Enqueue(TransportResult.Empty());

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            bool anyEvent = false;
            loop.AlertReceived += _ => anyEvent = true;
            loop.MalformedPayload += _ => anyEvent = true;
            loop.TransientErrorOccurred += _ => anyEvent = true;
            loop.FatalErrorOccurred += (_, __) => anyEvent = true;

            Assert.Equal(0, loop.ProcessResult(transport.Poll(TimeSpan.Zero)));
            Assert.Equal(0, loop.ProcessResult(transport.Poll(TimeSpan.Zero)));
            Assert.False(anyEvent);
            Assert.Equal(0, loop.MessagesReceived);
        }

        [Fact]
        public void HandlerThrowing_DoesNotKillTheLoop() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.EnqueueMessage(ValidPayload, Headers("dk-1"));
            transport.EnqueueMessage(ValidPayload.Replace("\"42\"", "\"43\""), Headers("dk-2"));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport);
            loop.AlertReceived += _ => throw new InvalidOperationException("handler bug");

            // SafeInvoke swallows handler exceptions; both records are still consumed.
            loop.ProcessResult(transport.Poll(TimeSpan.Zero));
            loop.ProcessResult(transport.Poll(TimeSpan.Zero));

            Assert.Equal(2, loop.MessagesReceived);
            Assert.Equal(2, loop.AlertsDispatched);
        }

        [Fact]
        public void Run_StopsOnFatalError() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.Enqueue(TransportResult.Fatal("invalid config", false));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport, new KafkaAlertDeduplicator(),
                TimeSpan.FromMilliseconds(10));
            ManualResetEventSlim fatalSeen = new ManualResetEventSlim(false);
            loop.FatalErrorOccurred += (_, __) => fatalSeen.Set();

            using (CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(5))) {
                loop.Run(cts.Token);
            }

            Assert.True(fatalSeen.IsSet, "loop should have reported the fatal error");
            Assert.False(loop.IsRunning);
        }

        [Fact]
        public void Run_TransportThrowing_IsTreatedAsTransient() {
            FakeKafkaTransport transport = new FakeKafkaTransport { ThrowOnPoll = true };

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport, new KafkaAlertDeduplicator(),
                TimeSpan.FromMilliseconds(10));
            int transientCount = 0;
            loop.TransientErrorOccurred += _ => Interlocked.Increment(ref transientCount);

            using (CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300))) {
                loop.Run(cts.Token);
            }

            Assert.True(transientCount > 0, "a throwing transport must be treated as transient, not fatal");
        }

        [Fact]
        public void StartStop_BackgroundLoopRunsAndStops() {
            FakeKafkaTransport transport = new FakeKafkaTransport();
            transport.EnqueueMessage(ValidPayload, Headers("dk-bg"));

            KafkaConsumerLoop loop = new KafkaConsumerLoop(transport, new KafkaAlertDeduplicator(),
                TimeSpan.FromMilliseconds(20));
            ManualResetEventSlim alertSeen = new ManualResetEventSlim(false);
            loop.AlertReceived += _ => alertSeen.Set();

            loop.Start();
            Assert.True(loop.IsRunning);

            bool alerted = alertSeen.Wait(TimeSpan.FromSeconds(5));
            loop.Stop();

            Assert.True(alerted, "background loop should deliver the queued alert");
            Assert.False(loop.IsRunning);
        }
    }
}