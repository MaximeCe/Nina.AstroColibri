/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Threading;
using NINA.Core.Utility;
using NINA.Core.Utility.Notification;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Confluent;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// NINA-side glue for the Kafka alert source. Owns the transport, the
    /// consume loop and the Auto/Kafka/REST state machine, and dispatches
    /// adapted alerts into the existing event pipeline
    /// (<see cref="AstrocolibriAPI.AstroColibriAPI.InsertKafkaEvent"/>).
    ///
    /// Lifecycle: <see cref="Start"/> is called from the plugin constructor
    /// (after options are initialized), <see cref="Stop"/> from Teardown.
    /// When no credentials are configured (or Kafka fails fatally), the
    /// service stays idle and the plugin keeps using REST polling exactly as
    /// before.
    /// </summary>
    public class AstroColibriKafkaService {

        private readonly Astrocolibri ac;
        private readonly AstrocolibriOptions.AstrocolibriOptions options;

        private AlertSourceManager manager;
        private IKafkaTransport transport;
        private KafkaConsumerLoop loop;
        private Timer windowTimer;
        private int started;
        private int stopped;

        public AstroColibriKafkaService(Astrocolibri ac, AstrocolibriOptions.AstrocolibriOptions options) {
            this.ac = ac;
            this.options = options;
        }

        /// <summary>Current state of the alert source machine.</summary>
        public AlertSourceState State {
            get {
                AlertSourceManager m = manager;
                return m != null ? m.State : AlertSourceState.Idle;
            }
        }

        /// <summary>
        /// Starts the alert source according to the configured options.
        /// Never throws: any failure degrades to REST polling.
        /// </summary>
        public void Start() {
            if (Interlocked.Exchange(ref started, 1) != 0)
                return;

            try {
                KafkaAlertSource source = KafkaAlertSourceParser.Parse(options.AlertSource, KafkaAlertSource.Auto);
                manager = new AlertSourceManager(source);
                manager.StateChanged += OnManagerStateChanged;
                manager.RestFallbackChosen += OnRestFallbackChosen;

                KafkaConnectionSettings settings = options.BuildKafkaSettings();
                AlertSourceState initial = manager.Begin(settings);
                Logger.Info("Astro-Colibri alert source configured as " + source + " (state " + initial + "): " + settings.Describe());

                if (manager.ShouldRunKafka)
                    StartKafka(settings);
            } catch (Exception ex) {
                Logger.Error(ex);
                Notification.ShowWarning("Astro-Colibri: Kafka setup failed (" + ex.Message + "). Using REST polling.");
            }
        }

        /// <summary>
        /// Stops the Kafka consumer (plugin teardown). REST polling is
        /// unaffected.
        /// </summary>
        public void Stop() {
            if (Interlocked.Exchange(ref stopped, 1) != 0)
                return;

            try {
                windowTimer?.Dispose();
                windowTimer = null;
                loop?.Stop();
                transport?.Dispose();
            } catch (Exception ex) {
                Logger.Error(ex);
            }

            Logger.Info("Astro-Colibri Kafka service stopped.");
        }

        private void StartKafka(KafkaConnectionSettings settings) {
            try {
                ConfluentKafkaTransport confluentTransport = new ConfluentKafkaTransport(settings, "NINA-AstroColibri");
                confluentTransport.Connected += OnTransportConnected;
                confluentTransport.LogEntry += OnTransportLog;
                transport = confluentTransport;

                loop = new KafkaConsumerLoop(confluentTransport);
                loop.AlertReceived += OnAlertReceived;
                loop.RawMessageReceived += OnRawMessage;
                loop.MalformedPayload += OnMalformedPayload;
                loop.TransientErrorOccurred += OnTransientError;
                loop.FatalErrorOccurred += OnFatalError;
                loop.Start();

                // Bounded connection window: if the broker never accepts the
                // connection (unreachable, credentials rejected without a
                // recognizable log line), fall back to REST after the window.
                windowTimer = new Timer(_ => {
                    try {
                        if (manager != null && manager.CheckConnectionWindow())
                            StopKafkaComponents("connection window expired");
                    } catch (Exception ex) {
                        Logger.Error(ex);
                    }
                }, null, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));

                Logger.Info("Astro-Colibri Kafka consumer started: " + settings.Describe());
            } catch (Exception ex) {
                Logger.Error(ex);
                Notification.ShowWarning("Astro-Colibri: Kafka consumer could not start (" + ex.Message + "). Using REST polling.");
                manager?.OnKafkaFatal("Kafka consumer could not start: " + ex.Message, false);
                StopKafkaComponents("start failure");
            }
        }

        private void OnTransportConnected() {
            try {
                manager?.OnKafkaConnected();
                Logger.Info("Astro-Colibri Kafka connected (group joined, partitions assigned).");
            } catch (Exception ex) {
                Logger.Error(ex);
            }
        }

        private void OnTransportLog(string facility, int level, string message) {
            // librdkafka logs are verbose; only warn-level and worse are kept.
            if (level <= 4) // syslog: 0 emerg ... 4 warning, 5 notice, 6 info, 7 debug
                Logger.Warning("librdkafka[" + facility + "]: " + message);
        }

        private void OnAlertReceived(KafkaAlertEvent ev) {
            try {
                Astrocolibri.API.InsertKafkaEvent(ev);
            } catch (Exception ex) {
                // Dispatch bugs must never kill the consume loop.
                Logger.Error(ex);
            }
        }

        private void OnRawMessage(KafkaAlertMessage msg) {
            // Hook for the smoke test / diagnostics; intentionally quiet.
        }

        private void OnMalformedPayload(string reason) {
            Logger.Warning("Astro-Colibri Kafka: malformed payload skipped: " + reason);
        }

        private void OnTransientError(string reason) {
            Logger.Info("Astro-Colibri Kafka: transient error, staying connected: " + reason);
        }

        private void OnFatalError(string reason, bool isAuthError) {
            Logger.Warning("Astro-Colibri Kafka: fatal error: " + reason);
            string suffix = isAuthError
                ? " Check your Kafka username/password in the plugin options."
                : string.Empty;
            Notification.ShowWarning("Astro-Colibri Kafka failed: " + reason + suffix + " Falling back to REST polling.", new TimeSpan(0, 0, 30));
            manager?.OnKafkaFatal(reason, isAuthError);
            StopKafkaComponents("fatal error");
        }

        private void OnManagerStateChanged(AlertSourceState oldState, AlertSourceState newState) {
            Logger.Info("Astro-Colibri alert source state: " + oldState + " -> " + newState);
        }

        private void OnRestFallbackChosen(string reason) {
            Logger.Info("Astro-Colibri using REST polling: " + reason);
        }

        private void StopKafkaComponents(string cause) {
            try {
                windowTimer?.Dispose();
                windowTimer = null;
                loop?.Stop();
                transport?.Dispose();
                Logger.Info("Astro-Colibri Kafka consumer stopped (" + cause + ").");
            } catch (Exception ex) {
                Logger.Error(ex);
            }
        }
    }
}