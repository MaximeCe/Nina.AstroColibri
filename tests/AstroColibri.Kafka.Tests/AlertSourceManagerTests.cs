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
    /// Auto/Kafka/REST state machine: fallback triggering, bounded connection
    /// window, legacy REST behaviour. Pure logic, injectable clock.
    /// </summary>
    public class AlertSourceManagerTests {

        private static KafkaConnectionSettings Settings(bool withCredentials, string topic = KafkaTopics.AllJson) {
            return new KafkaConnectionSettings {
                Username = withCredentials ? "testuser" : "",
                Password = withCredentials ? "testpassword" : "",
                Topic = topic,
                GroupIdSuffix = ""
            };
        }

        /// <summary>Clock the tests can advance manually.</summary>
        private class FakeClock {
            public DateTime Now = new DateTime(2026, 12, 26, 12, 0, 0, DateTimeKind.Utc);
            public DateTime UtcNow => Now;
            public void Advance(TimeSpan delta) {
                Now = Now.Add(delta);
            }
        }

        [Fact]
        public void RestMode_NeverTouchesKafka() {
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Rest);

            AlertSourceState state = manager.Begin(Settings(withCredentials: true));

            Assert.Equal(AlertSourceState.RestOnly, state);
            Assert.False(manager.ShouldRunKafka);
            Assert.True(manager.ShouldUseRest);

            // Even a fatal error must not change REST-only behaviour.
            manager.OnKafkaFatal("should be ignored", false);
            Assert.Equal(AlertSourceState.RestOnly, manager.State);
        }

        [Fact]
        public void AutoMode_WithCredentials_StartsKafka() {
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto);

            AlertSourceState state = manager.Begin(Settings(withCredentials: true));

            Assert.Equal(AlertSourceState.KafkaStarting, state);
            Assert.True(manager.ShouldRunKafka);
            Assert.False(manager.ShouldUseRest);
        }

        [Fact]
        public void AutoMode_WithoutCredentials_UsesRestOnly() {
            List<string> fallbackReasons = new List<string>();
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto);
            manager.RestFallbackChosen += fallbackReasons.Add;

            AlertSourceState state = manager.Begin(Settings(withCredentials: false));

            Assert.Equal(AlertSourceState.RestOnly, state);
            Assert.False(manager.ShouldRunKafka);
            Assert.True(manager.ShouldUseRest);
            Assert.Single(fallbackReasons);
            Assert.Contains("No Kafka credentials", fallbackReasons[0]);
        }

        [Fact]
        public void KafkaMode_WithoutCredentials_FallsBackWithWarning() {
            List<string> fallbackReasons = new List<string>();
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Kafka);
            manager.RestFallbackChosen += fallbackReasons.Add;

            AlertSourceState state = manager.Begin(Settings(withCredentials: false));

            // Explicit Kafka selection still degrades to REST so alerts keep
            // flowing, but the state is RestFallback (the caller warns).
            Assert.Equal(AlertSourceState.RestFallback, state);
            Assert.True(manager.ShouldUseRest);
            Assert.Single(fallbackReasons);
            Assert.Contains("no credentials", fallbackReasons[0], StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void KafkaMode_WithCredentials_StartsKafka() {
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Kafka);

            AlertSourceState state = manager.Begin(Settings(withCredentials: true));

            Assert.Equal(AlertSourceState.KafkaStarting, state);
            Assert.True(manager.ShouldRunKafka);
        }

        [Fact]
        public void Connected_TransitionsToKafkaActive() {
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto);
            manager.Begin(Settings(withCredentials: true));

            manager.OnKafkaConnected();

            Assert.Equal(AlertSourceState.KafkaActive, manager.State);
            Assert.True(manager.ShouldRunKafka);
        }

        [Fact]
        public void FatalError_TriggersRestFallback() {
            List<string> fallbackReasons = new List<string>();
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto);
            manager.Begin(Settings(withCredentials: true));
            manager.RestFallbackChosen += fallbackReasons.Add;

            manager.OnKafkaFatal("SASL authentication failed", true);

            Assert.Equal(AlertSourceState.RestFallback, manager.State);
            Assert.True(manager.ShouldUseRest);
            Assert.False(manager.ShouldRunKafka);
            Assert.Single(fallbackReasons);
            Assert.Contains("SASL", fallbackReasons[0]);
        }

        [Fact]
        public void ConnectionWindow_Expires_FallsBackToRest() {
            FakeClock clock = new FakeClock();
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto,
                () => clock.UtcNow, TimeSpan.FromSeconds(60));
            manager.Begin(Settings(withCredentials: true));

            // Still inside the window: no fallback.
            clock.Advance(TimeSpan.FromSeconds(30));
            Assert.False(manager.CheckConnectionWindow());
            Assert.Equal(AlertSourceState.KafkaStarting, manager.State);

            // Window expired: fallback triggered.
            clock.Advance(TimeSpan.FromSeconds(31));
            Assert.True(manager.CheckConnectionWindow());
            Assert.Equal(AlertSourceState.RestFallback, manager.State);
            Assert.True(manager.ShouldUseRest);
        }

        [Fact]
        public void ConnectionWindow_ConnectedInTime_NoFallback() {
            FakeClock clock = new FakeClock();
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto,
                () => clock.UtcNow, TimeSpan.FromSeconds(60));
            manager.Begin(Settings(withCredentials: true));

            clock.Advance(TimeSpan.FromSeconds(10));
            manager.OnKafkaConnected();

            clock.Advance(TimeSpan.FromSeconds(120));
            Assert.False(manager.CheckConnectionWindow());
            Assert.Equal(AlertSourceState.KafkaActive, manager.State);
        }

        [Fact]
        public void StateChanged_RaisedOnTransitions() {
            List<string> transitions = new List<string>();
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto);
            manager.StateChanged += (oldState, newState) => transitions.Add(oldState + "->" + newState);

            manager.Begin(Settings(withCredentials: true));
            manager.OnKafkaConnected();
            manager.OnKafkaFatal("boom", false);

            Assert.Equal(new[] { "Idle->KafkaStarting", "KafkaStarting->KafkaActive", "KafkaActive->RestFallback" },
                transitions);
        }

        [Fact]
        public void Begin_NullSettings_Throws() {
            AlertSourceManager manager = new AlertSourceManager(KafkaAlertSource.Auto);
            Assert.Throws<ArgumentNullException>(() => manager.Begin(null));
        }
    }
}