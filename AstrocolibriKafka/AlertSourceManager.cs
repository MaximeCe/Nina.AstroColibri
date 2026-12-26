/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// State of the alert source selection (Auto / Kafka / REST).
    /// </summary>
    public enum AlertSourceState {
        /// <summary>Not started yet.</summary>
        Idle,

        /// <summary>Kafka consumer is starting / trying to connect.</summary>
        KafkaStarting,

        /// <summary>Kafka stream is live and delivering.</summary>
        KafkaActive,

        /// <summary>Kafka failed fatally; REST polling takes over (Auto mode).</summary>
        RestFallback,

        /// <summary>REST polling is the only source (Rest mode or no Kafka config).</summary>
        RestOnly
    }

    /// <summary>
    /// Pure state machine deciding which alert source is active:
    ///
    /// - Rest:     never touch Kafka (legacy behavior, untouched).
    /// - Kafka:    Kafka only; failures are reported, no silent fallback.
    /// - Auto:     try Kafka first; when credentials are missing or the
    ///             connection fails fatally, fall back to REST polling and
    ///             log why.
    ///
    /// The manager holds no threads and no Kafka objects; the caller (the
    /// NINA-side service) drives it with transport outcomes. This keeps the
    /// fallback logic unit testable on any OS.
    /// </summary>
    public class AlertSourceManager {

        /// <summary>Default bounded window to wait for a Kafka connection.</summary>
        public static readonly TimeSpan DefaultConnectionWindow = TimeSpan.FromSeconds(60);

        private readonly KafkaAlertSource configuredSource;
        private readonly Func<DateTime> clock;
        private readonly TimeSpan connectionWindow;
        private AlertSourceState state = AlertSourceState.Idle;
        private DateTime kafkaStartedUtc;

        public AlertSourceManager(KafkaAlertSource configuredSource)
            : this(configuredSource, null, DefaultConnectionWindow) {
        }

        public AlertSourceManager(KafkaAlertSource configuredSource, Func<DateTime> clock, TimeSpan connectionWindow) {
            this.configuredSource = configuredSource;
            this.clock = clock ?? (() => DateTime.UtcNow);
            this.connectionWindow = connectionWindow <= TimeSpan.Zero ? DefaultConnectionWindow : connectionWindow;
        }

        /// <summary>The configured source (Auto / Kafka / REST).</summary>
        public KafkaAlertSource ConfiguredSource => configuredSource;

        /// <summary>Current state.</summary>
        public AlertSourceState State => state;

        /// <summary>
        /// Raised whenever the state changes. The NINA-side service uses this
        /// to start/stop the Kafka consumer and to inform the user.
        /// </summary>
        public event Action<AlertSourceState, AlertSourceState> StateChanged;

        /// <summary>
        /// Raised with a human readable reason whenever the manager decides to
        /// use REST (fallback or Rest mode).
        /// </summary>
        public event Action<string> RestFallbackChosen;

        /// <summary>
        /// Call once at startup with the outcome of the credential check.
        /// Returns the state the manager ended up in.
        /// </summary>
        public AlertSourceState Begin(KafkaConnectionSettings settings) {
            if (settings == null)
                throw new ArgumentNullException(nameof(settings));

            switch (configuredSource) {
                case KafkaAlertSource.Rest:
                    SetState(AlertSourceState.RestOnly);
                    break;

                case KafkaAlertSource.Kafka:
                    // Explicit Kafka selection. Missing credentials are a
                    // user-facing configuration error; we still fall back to
                    // REST so the plugin keeps working, but the caller shows
                    // a warning (the user asked for Kafka, not REST).
                    if (!settings.HasCredentials) {
                        SetState(AlertSourceState.RestFallback);
                        RaiseRestFallback("Alert source is set to Kafka but no credentials are configured; falling back to REST polling.");
                    } else {
                        SetState(AlertSourceState.KafkaStarting);
                        kafkaStartedUtc = clock();
                    }
                    break;

                case KafkaAlertSource.Auto:
                default:
                    if (!settings.HasCredentials) {
                        SetState(AlertSourceState.RestOnly);
                        RaiseRestFallback("No Kafka credentials configured; using REST polling.");
                    } else {
                        SetState(AlertSourceState.KafkaStarting);
                        kafkaStartedUtc = clock();
                    }
                    break;
            }

            return state;
        }

        /// <summary>
        /// Call when the Kafka transport reported its first successful broker
        /// interaction (message or partition EOF).
        /// </summary>
        public void OnKafkaConnected() {
            if (state == AlertSourceState.KafkaStarting || state == AlertSourceState.KafkaActive)
                SetState(AlertSourceState.KafkaActive);
        }

        /// <summary>
        /// Call on a fatal Kafka error (auth, config, unrecoverable).
        /// Triggers the REST fallback (Auto and Kafka modes alike) so alerts
        /// keep flowing; the caller shows the reason to the user.
        /// </summary>
        public void OnKafkaFatal(string reason, bool isAuthError) {
            if (configuredSource == KafkaAlertSource.Rest)
                return;

            SetState(AlertSourceState.RestFallback);
            RaiseRestFallback(reason);
        }

        /// <summary>
        /// True when the manager says the Kafka consumer should be running.
        /// </summary>
        public bool ShouldRunKafka =>
            state == AlertSourceState.KafkaStarting || state == AlertSourceState.KafkaActive;

        /// <summary>
        /// True when REST polling should serve alerts now.
        /// </summary>
        public bool ShouldUseRest =>
            state == AlertSourceState.RestOnly || state == AlertSourceState.RestFallback;

        /// <summary>
        /// Bounded retry window check: if Kafka has not connected within
        /// <see cref="DefaultConnectionWindow"/> since <see cref="Begin"/>,
        /// treat it as a connection failure and fall back to REST (Auto/Kafka
        /// modes). Call periodically while in KafkaStarting state.
        /// Returns true when the window expired and fallback was triggered.
        /// </summary>
        public bool CheckConnectionWindow() {
            if (state != AlertSourceState.KafkaStarting)
                return false;

            if (clock() - kafkaStartedUtc < connectionWindow)
                return false;

            string reason = "Kafka did not connect within " +
                            (int)Math.Ceiling(connectionWindow.TotalSeconds) +
                            " s (broker unreachable or credentials rejected).";
            OnKafkaFatal(reason, false);
            return true;
        }

        private void SetState(AlertSourceState newState) {
            AlertSourceState old = state;
            if (old == newState)
                return;
            state = newState;
            StateChanged?.Invoke(old, newState);
        }

        private void RaiseRestFallback(string reason) {
            RestFallbackChosen?.Invoke(reason);
        }
    }
}