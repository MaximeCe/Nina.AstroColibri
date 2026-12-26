using System.ComponentModel.Composition;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Documents;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriOptions {

    [Export(typeof(ResourceDictionary))]
    public partial class AstrocolibriOptionsTemplates : ResourceDictionary {

        public AstrocolibriOptionsTemplates() {
            InitializeComponent();
        }

        private void WebPageClick(object sender, RoutedEventArgs e) {
            Hyperlink link = e.OriginalSource as Hyperlink;
            Process.Start(new ProcessStartInfo(link.NavigateUri.AbsoluteUri) { UseShellExecute = true });
            e.Handled = true;
        }

        /// <summary>
        /// Shows the stored Kafka password in the masked field when the
        /// options page is opened. The value is never logged.
        /// </summary>
        private void KafkaPasswordLoaded(object sender, RoutedEventArgs e) {
            if (sender is PasswordBox pb) {
                AstrocolibriOptions options = ChristophNieswand.NINA.Astrocolibri.Astrocolibri.AstroColibriOptions;
                if (options != null && !string.IsNullOrEmpty(options.KafkaPassword)) {
                    pb.Password = options.KafkaPassword;
                }
            }
        }

        /// <summary>
        /// Persists the Kafka password when the user types. Stored like the
        /// other plugin settings (PluginOptionsAccessor), never logged.
        /// </summary>
        private void KafkaPasswordChanged(object sender, RoutedEventArgs e) {
            if (sender is PasswordBox pb) {
                AstrocolibriOptions options = ChristophNieswand.NINA.Astrocolibri.Astrocolibri.AstroColibriOptions;
                if (options != null) {
                    options.KafkaPassword = pb.Password;
                }
            }
        }
    }
}