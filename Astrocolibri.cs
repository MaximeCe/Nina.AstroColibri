using ChristophNieswand.NINA.Astrocolibri.AstrocolibriAPI;
using NINA.Core.Utility;
using NINA.Plugin;
using NINA.Plugin.Interfaces;
using NINA.Profile.Interfaces;
using System;
using System.ComponentModel;
using System.ComponentModel.Composition;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using System.Windows.Input;
using Settings = ChristophNieswand.NINA.Astrocolibri.Properties.Settings;

namespace ChristophNieswand.NINA.Astrocolibri {

    [Export(typeof(IPluginManifest))]
    public class Astrocolibri : PluginBase, INotifyPropertyChanged {
        public readonly IPluginOptionsAccessor pluginSettings;
        private readonly IProfileService profileService;

        #region Members

        public static AstroColibriAPI API { get; set; } = null;

        public static AstrocolibriOptions.AstrocolibriOptions AstroColibriOptions { get; private set; }

        public static AstrocolibriDockables.AstrocolibriDockable AstroColibriDockable { get; set; } = null;

        /// <summary>
        /// Kafka real-time alert service (Auto/Kafka/REST source selection).
        /// Null when the plugin runs in pure REST mode without Kafka support.
        /// </summary>
        public static AstrocolibriKafka.AstroColibriKafkaService KafkaService { get; private set; } = null;

        #endregion Members

        #region Constructor

        [ImportingConstructor]
        public Astrocolibri(IProfileService profileService) {
            if (Settings.Default.UpdateSettings) {
                Settings.Default.Upgrade();
                Settings.Default.UpdateSettings = false;
                CoreUtil.SaveSettings(Settings.Default);
            }

            this.profileService = profileService;

            AstroColibriOptions = new AstrocolibriOptions.AstrocolibriOptions(this, this.profileService);

            API = new AstroColibriAPI();

            this.profileService.ProfileChanged += ProfileService_ProfileChanged;

            OpenJSONFolderDiagCommand = new GalaSoft.MvvmLight.Command.RelayCommand(OpenJSONFolderDiag);

            // Real-time Kafka alert source (Auto/Kafka/REST). Degrades to the
            // existing REST polling when no credentials are configured.
            RestartKafkaService();
        }

        /// <summary>
        /// (Re)creates and starts the Kafka alert service. Called at startup
        /// and after a profile change (options are per profile).
        /// </summary>
        private void RestartKafkaService() {
            try {
                KafkaService?.Stop();
                KafkaService = new AstrocolibriKafka.AstroColibriKafkaService(this, AstroColibriOptions);
                KafkaService.Start();
            } catch (Exception ex) {
                Logger.Error(ex);
            }
        }

        #endregion Constructor

        public override Task Teardown() {
            profileService.ProfileChanged -= ProfileService_ProfileChanged;

            KafkaService?.Stop();
            KafkaService = null;

            return base.Teardown();
        }

        public void ProfileService_ProfileChanged(object sender, EventArgs e) {
            AstroColibriOptions.InitializeOptions();
            RaisePropertyChanged(nameof(AstroColibriOptions.Uid));
            RaisePropertyChanged(nameof(AstroColibriOptions.WaitMinMinutes));
            RaisePropertyChanged(nameof(AstroColibriOptions.CheckMinutes));
            RaisePropertyChanged(nameof(AstroColibriOptions.JSONFilePath));
            RaisePropertyChanged(nameof(AstroColibriOptions.KeepFilesDays));
            RaisePropertyChanged(nameof(AstroColibriOptions.MinAltitude));
            RaisePropertyChanged(nameof(AstroColibriOptions.TestMode));
            RaisePropertyChanged(nameof(AstroColibriOptions.SaveSequence));
            RaisePropertyChanged(nameof(AstroColibriOptions.DsoTemplate));
            RaisePropertyChanged(nameof(AstroColibriOptions.AlertSource));
            RaisePropertyChanged(nameof(AstroColibriOptions.KafkaUsername));
            RaisePropertyChanged(nameof(AstroColibriOptions.KafkaTopic));
            RaisePropertyChanged(nameof(AstroColibriOptions.KafkaGroupIdSuffix));

            // Options are per profile: restart the Kafka service so the new
            // profile's alert source / credentials take effect.
            RestartKafkaService();
        }

        public event PropertyChangedEventHandler PropertyChanged;

        public void RaisePropertyChanged([CallerMemberName] string propertyName = null) {
            PropertyChanged?.Invoke(AstroColibriOptions, new PropertyChangedEventArgs(propertyName));
        }

        private void OpenJSONFolderDiag() {
            using (var diag = new System.Windows.Forms.FolderBrowserDialog()) {
                if (Directory.Exists(AstroColibriOptions.JSONFilePath)) {
                    diag.SelectedPath = AstroColibriOptions.JSONFilePath;
                }

                System.Windows.Forms.DialogResult result = diag.ShowDialog();
                if (result == System.Windows.Forms.DialogResult.OK) {
                    if (Directory.Exists(diag.SelectedPath)) {
                        AstroColibriOptions.JSONFilePath = diag.SelectedPath;
                    }
                }
            }
        }

        public ICommand OpenJSONFolderDiagCommand { get; }
    }
}