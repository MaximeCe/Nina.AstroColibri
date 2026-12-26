using NINA.Core.Utility;
using NINA.Profile;
using NINA.Profile.Interfaces;
using System;
using System.ComponentModel;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriOptions {

    /// <summary>
    /// This class helps to maintain profile changes
    /// </summary>
    public class AstrocolibriOptions : BaseINPC, INotifyPropertyChanged {
        private readonly PluginOptionsAccessor optionsAccessor;
        public readonly IProfileService profileService;
        private readonly Astrocolibri ac;

        public AstrocolibriOptions(Astrocolibri AC, IProfileService profileService) {
            var guid = PluginOptionsAccessor.GetAssemblyGuid(typeof(AstrocolibriOptions));
            if (guid == null) {
                throw new Exception($"Guid not found in assembly metadata");
            }
            this.profileService = profileService;
            ac = AC;

            optionsAccessor = new PluginOptionsAccessor(profileService, guid.Value);

            InitializeOptions();
        }

        public void InitializeOptions() {
            waitMinMinutes = optionsAccessor.GetValueInt32(nameof(WaitMinMinutes), Properties.Settings.Default.WaitMinMinutes);
            checkMinutes = optionsAccessor.GetValueInt32(nameof(CheckMinutes), Properties.Settings.Default.CheckMinutes);
            uid = optionsAccessor.GetValueString(nameof(Uid), Properties.Settings.Default.AstroColibriUID);
            apiUrl = optionsAccessor.GetValueString(nameof(ApiUrl), Properties.Settings.Default.AstroColibriAPIUrl);
            jsonFilePath = optionsAccessor.GetValueString(nameof(JSONFilePath), Environment.ExpandEnvironmentVariables(Properties.Settings.Default.JSONFilePath));
            keepFilesDays = optionsAccessor.GetValueInt32(nameof(KeepFilesDays), Properties.Settings.Default.KeepFilesDays);
            minAltitude = optionsAccessor.GetValueDouble(nameof(MinAltitude), Properties.Settings.Default.MinAltitude);
            testMode = optionsAccessor.GetValueBoolean(nameof(TestMode), Properties.Settings.Default.Testmode);
            saveSequence = optionsAccessor.GetValueBoolean(nameof(SaveSequence), Properties.Settings.Default.SaveSequence);
            dsoTemplate = optionsAccessor.GetValueString(nameof(DsoTemplate), Properties.Settings.Default.DSOTemplate);
            alertSource = optionsAccessor.GetValueString(nameof(AlertSource), Properties.Settings.Default.KafkaAlertSource);
            kafkaUsername = optionsAccessor.GetValueString(nameof(KafkaUsername), Properties.Settings.Default.KafkaUsername);
            kafkaPassword = optionsAccessor.GetValueString(nameof(KafkaPassword), Properties.Settings.Default.KafkaPassword);
            kafkaTopic = optionsAccessor.GetValueString(nameof(KafkaTopic), Properties.Settings.Default.KafkaTopic);
            kafkaGroupIdSuffix = optionsAccessor.GetValueString(nameof(KafkaGroupIdSuffix), Properties.Settings.Default.KafkaGroupIdSuffix);
        }

        private string uid;

        public string Uid {
            get => uid;
            set {
                if (uid != value) {
                    Logger.Debug($"Set User ID={value}");
                    uid = value;
                    optionsAccessor.SetValueString(nameof(Uid), uid);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private int waitMinMinutes;

        public int WaitMinMinutes {
            get => waitMinMinutes;
            set {
                if (value < 10)
                    value = 10;
                if (waitMinMinutes != value) {
                    Logger.Debug($"Set Wait minimum minutes={value}");
                    waitMinMinutes = value;
                    optionsAccessor.SetValueInt32(nameof(WaitMinMinutes), waitMinMinutes);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private int checkMinutes;

        public int CheckMinutes {
            get => checkMinutes;
            set {
                if (value < 10)
                    value = 10;
                if (value > 1440)
                    value = 1440;
                if (checkMinutes != value) {
                    Logger.Debug($"Set check minutes={value}");
                    checkMinutes = value;
                    optionsAccessor.SetValueInt32(nameof(CheckMinutes), checkMinutes);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string apiUrl;

        public string ApiUrl {
            get {
                return Properties.Settings.Default.AstroColibriAPIUrl;
            }
            set {
                if (apiUrl != value) {
                    Logger.Debug($"Set Astro-Colibri API URL={value}");
                    apiUrl = value;
                    Properties.Settings.Default.AstroColibriAPIUrl = apiUrl;
                    CoreUtil.SaveSettings(Properties.Settings.Default);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string webUrl;

        public string WebUrl {
            get {
                return Properties.Settings.Default.AstroColibriWebUrl;
            }
            set {
                if (webUrl != value) {
                    Logger.Debug($"Set Astro-Colibri Web URL={value}");
                    webUrl = value;
                    Properties.Settings.Default.AstroColibriWebUrl = webUrl;
                    CoreUtil.SaveSettings(Properties.Settings.Default);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string jsonFilePath;

        public string JSONFilePath {
            get => jsonFilePath;
            set {
                if (value == "")
                    value = Environment.ExpandEnvironmentVariables(Properties.Settings.Default.JSONFilePath);
                if (jsonFilePath != value) {
                    Logger.Debug($"Set JSON File Path={value}");
                    jsonFilePath = value;
                    optionsAccessor.SetValueString(nameof(JSONFilePath), jsonFilePath);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private int keepFilesDays;

        public int KeepFilesDays {
            get => keepFilesDays;
            set {
                if (value < 1)
                    value = 1;
                if (keepFilesDays != value) {
                    Logger.Debug($"Set Keep Files Days={value}");
                    keepFilesDays = value;
                    optionsAccessor.SetValueInt32(nameof(KeepFilesDays), keepFilesDays);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private double minAltitude;

        public double MinAltitude {
            get => minAltitude;
            set {
                if (value < 0)
                    value = 0;
                if (minAltitude != value) {
                    Logger.Debug($"Set Minimum Altitude={value}");
                    minAltitude = value;
                    optionsAccessor.SetValueDouble(nameof(MinAltitude), minAltitude);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private bool testMode;

        public bool TestMode {
            get => testMode;
            set {
                if (testMode != value) {
                    Logger.Debug($"Set Testmode={value}");
                    testMode = value;
                    optionsAccessor.SetValueBoolean(nameof(TestMode), testMode);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private bool saveSequence;

        public bool SaveSequence {
            get => saveSequence;
            set {
                if (saveSequence != value) {
                    Logger.Debug($"Set SaveSequence={value}");
                    saveSequence = value;
                    optionsAccessor.SetValueBoolean(nameof(SaveSequence), saveSequence);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string dsoTemplate;

        public string DsoTemplate {
            get => dsoTemplate;
            set {
                if (dsoTemplate != value) {
                    Logger.Debug($"Set DSO Template={value}");
                    dsoTemplate = value;
                    optionsAccessor.SetValueString(nameof(DsoTemplate), dsoTemplate);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string alertSource = "Auto";

        /// <summary>
        /// Alert source selection: "Auto" (try Kafka, fall back to REST),
        /// "Kafka" (real-time Kafka stream only) or "Rest" (legacy polling).
        /// </summary>
        public string AlertSource {
            get => alertSource;
            set {
                string parsed = AstrocolibriKafka.KafkaAlertSourceParser.Parse(value, AstrocolibriKafka.KafkaAlertSource.Auto).ToString();
                if (alertSource != parsed) {
                    Logger.Debug($"Set Alert Source={parsed}");
                    alertSource = parsed;
                    optionsAccessor.SetValueString(nameof(AlertSource), alertSource);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string kafkaUsername = "";

        /// <summary>Astro-COLIBRI user name for the Kafka broker (also the group-id prefix).</summary>
        public string KafkaUsername {
            get => kafkaUsername;
            set {
                if (kafkaUsername != value) {
                    Logger.Debug("Set Kafka Username");
                    kafkaUsername = value;
                    optionsAccessor.SetValueString(nameof(KafkaUsername), kafkaUsername);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string kafkaPassword = "";

        /// <summary>
        /// Astro-COLIBRI password for the Kafka broker. Stored like the other
        /// plugin settings (PluginOptionsAccessor) but NEVER logged.
        /// </summary>
        public string KafkaPassword {
            get => kafkaPassword;
            set {
                if (kafkaPassword != value) {
                    Logger.Debug("Set Kafka Password"); // value intentionally not logged
                    kafkaPassword = value;
                    optionsAccessor.SetValueString(nameof(KafkaPassword), kafkaPassword);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string kafkaTopic = AstrocolibriKafka.KafkaTopics.DefaultTopic;

        /// <summary>Kafka topic to consume (see <see cref="AstrocolibriKafka.KafkaTopics"/>).</summary>
        public string KafkaTopic {
            get => kafkaTopic;
            set {
                string topic = string.IsNullOrWhiteSpace(value) ? AstrocolibriKafka.KafkaTopics.DefaultTopic : value.Trim();
                if (kafkaTopic != topic) {
                    Logger.Debug($"Set Kafka Topic={topic}");
                    kafkaTopic = topic;
                    optionsAccessor.SetValueString(nameof(KafkaTopic), kafkaTopic);
                    ac.RaisePropertyChanged();
                }
            }
        }

        private string kafkaGroupIdSuffix = "";

        /// <summary>
        /// Suffix appended to the user name to form the consumer group id
        /// (broker ACL requires the group id to start with "&lt;username&gt;.").
        /// </summary>
        public string KafkaGroupIdSuffix {
            get => kafkaGroupIdSuffix;
            set {
                if (kafkaGroupIdSuffix != value) {
                    Logger.Debug("Set Kafka Group Id Suffix");
                    kafkaGroupIdSuffix = value;
                    optionsAccessor.SetValueString(nameof(KafkaGroupIdSuffix), kafkaGroupIdSuffix);
                    ac.RaisePropertyChanged();
                }
            }
        }

        /// <summary>
        /// Builds the platform independent Kafka connection settings from the
        /// current options. Credential-free description via
        /// <see cref="AstrocolibriKafka.KafkaConnectionSettings.Describe"/>.
        /// </summary>
        public AstrocolibriKafka.KafkaConnectionSettings BuildKafkaSettings() {
            return new AstrocolibriKafka.KafkaConnectionSettings {
                Username = KafkaUsername ?? "",
                Password = KafkaPassword ?? "",
                Topic = string.IsNullOrWhiteSpace(KafkaTopic) ? AstrocolibriKafka.KafkaTopics.DefaultTopic : KafkaTopic.Trim(),
                GroupIdSuffix = KafkaGroupIdSuffix ?? ""
            };
        }
    }
}