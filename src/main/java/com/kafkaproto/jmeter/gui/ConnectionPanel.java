package com.kafkaproto.jmeter.gui;

import com.kafkaproto.jmeter.common.KafkaSettings;
import org.apache.jmeter.testelement.TestElement;

import javax.swing.BorderFactory;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JPasswordField;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;

/** Shared Swing form for connection settings, descriptor file and topic list. */
final class ConnectionPanel extends JPanel {

    private static final long serialVersionUID = 1L;

    final JTextField name = new JTextField(KafkaSettings.DEFAULT_NAME, 20);
    final JTextField bootstrap = new JTextField(40);
    final JComboBox<String> security = new JComboBox<>(new String[]{"SASL_SSL", "SASL_PLAINTEXT", "SSL", "PLAINTEXT"});
    final JComboBox<String> mechanism = new JComboBox<>(new String[]{"SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"});
    final JTextField user = new JTextField(20);
    final JPasswordField password = new JPasswordField(20);
    final JTextField trustStore = new JTextField(40);
    final JPasswordField trustStorePassword = new JPasswordField(20);
    final JComboBox<String> trustStoreType = new JComboBox<>(new String[]{"PKCS12", "JKS"});
    final JCheckBox noHostnameCheck = new JCheckBox("Disable server hostname verification");
    final JTextArea extra = new JTextArea(3, 40);
    final JTextField desc = new JTextField(40);
    final JTextArea topics = new JTextArea(5, 40);
    final JCheckBox ignoreUnknown = new JCheckBox("Ignore unknown JSON fields");
    private int row;

    ConnectionPanel(String nameLabel, boolean showIgnoreUnknown) {
        super(new GridBagLayout());
        setBorder(BorderFactory.createTitledBorder("Kafka connection"));
        addRow(nameLabel + " (registry name)", name);
        addRow("Bootstrap servers (host:port,...)", bootstrap);
        addRow("Security protocol", security);
        addRow("SASL mechanism", mechanism);
        addRow("Username", user);
        addRow("Password (use ${__P(kafka.pass)})", password);
        addRow("Truststore file", trustStore);
        addRow("Truststore password", trustStorePassword);
        addRow("Truststore type", trustStoreType);
        addRow("", noHostnameCheck);
        addRow("Extra properties (key=value per line)", new JScrollPane(extra));
        addRow("Descriptor file (.desc)", desc);
        addRow("Topics (alias|topic|type per line)", new JScrollPane(topics));
        if (showIgnoreUnknown) {
            addRow("", ignoreUnknown);
        }
    }

    private void addRow(String label, java.awt.Component c) {
        GridBagConstraints l = new GridBagConstraints();
        l.gridx = 0;
        l.gridy = row;
        l.anchor = GridBagConstraints.NORTHWEST;
        l.insets = new Insets(2, 4, 2, 8);
        super.add(new JLabel(label), l);
        GridBagConstraints f = new GridBagConstraints();
        f.gridx = 1;
        f.gridy = row;
        f.weightx = 1;
        f.fill = GridBagConstraints.HORIZONTAL;
        f.insets = new Insets(2, 0, 2, 4);
        super.add(c, f);
        row++;
    }

    void modify(TestElement te) {
        te.setProperty(KafkaSettings.P_NAME, name.getText().trim());
        te.setProperty(KafkaSettings.P_BOOTSTRAP, bootstrap.getText().trim());
        te.setProperty(KafkaSettings.P_SECURITY, String.valueOf(security.getSelectedItem()));
        te.setProperty(KafkaSettings.P_MECHANISM, String.valueOf(mechanism.getSelectedItem()));
        te.setProperty(KafkaSettings.P_USER, user.getText());
        te.setProperty(KafkaSettings.P_PASSWORD, new String(password.getPassword()));
        te.setProperty(KafkaSettings.P_TS_LOCATION, trustStore.getText().trim());
        te.setProperty(KafkaSettings.P_TS_PASSWORD, new String(trustStorePassword.getPassword()));
        te.setProperty(KafkaSettings.P_TS_TYPE, String.valueOf(trustStoreType.getSelectedItem()));
        te.setProperty(KafkaSettings.P_NO_HOSTNAME_CHECK, noHostnameCheck.isSelected());
        te.setProperty(KafkaSettings.P_EXTRA, extra.getText());
        te.setProperty(KafkaSettings.P_DESC, desc.getText().trim());
        te.setProperty(KafkaSettings.P_TOPICS, topics.getText());
        te.setProperty(KafkaSettings.P_IGNORE_UNKNOWN, ignoreUnknown.isSelected());
    }

    void configure(TestElement te) {
        name.setText(orDefault(te.getPropertyAsString(KafkaSettings.P_NAME), KafkaSettings.DEFAULT_NAME));
        bootstrap.setText(te.getPropertyAsString(KafkaSettings.P_BOOTSTRAP));
        select(security, te.getPropertyAsString(KafkaSettings.P_SECURITY), "SASL_SSL");
        select(mechanism, te.getPropertyAsString(KafkaSettings.P_MECHANISM), "SCRAM-SHA-512");
        user.setText(te.getPropertyAsString(KafkaSettings.P_USER));
        password.setText(te.getPropertyAsString(KafkaSettings.P_PASSWORD));
        trustStore.setText(te.getPropertyAsString(KafkaSettings.P_TS_LOCATION));
        trustStorePassword.setText(te.getPropertyAsString(KafkaSettings.P_TS_PASSWORD));
        select(trustStoreType, te.getPropertyAsString(KafkaSettings.P_TS_TYPE), "PKCS12");
        noHostnameCheck.setSelected(te.getPropertyAsBoolean(KafkaSettings.P_NO_HOSTNAME_CHECK));
        extra.setText(te.getPropertyAsString(KafkaSettings.P_EXTRA));
        desc.setText(te.getPropertyAsString(KafkaSettings.P_DESC));
        topics.setText(te.getPropertyAsString(KafkaSettings.P_TOPICS));
        ignoreUnknown.setSelected(te.getPropertyAsBoolean(KafkaSettings.P_IGNORE_UNKNOWN));
    }

    void clear() {
        name.setText(KafkaSettings.DEFAULT_NAME);
        bootstrap.setText("");
        security.setSelectedItem("SASL_SSL");
        mechanism.setSelectedItem("SCRAM-SHA-512");
        user.setText("");
        password.setText("");
        trustStore.setText("");
        trustStorePassword.setText("");
        trustStoreType.setSelectedItem("PKCS12");
        noHostnameCheck.setSelected(false);
        extra.setText("");
        desc.setText("");
        topics.setText("");
        ignoreUnknown.setSelected(false);
    }

    private static void select(JComboBox<String> box, String value, String def) {
        box.setSelectedItem(value == null || value.isEmpty() ? def : value);
        if (box.getSelectedItem() == null) {
            box.setSelectedItem(def);
        }
    }

    private static String orDefault(String s, String def) {
        return s == null || s.isEmpty() ? def : s;
    }
}
