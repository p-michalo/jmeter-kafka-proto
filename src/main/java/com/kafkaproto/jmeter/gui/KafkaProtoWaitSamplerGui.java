package com.kafkaproto.jmeter.gui;

import com.kafkaproto.jmeter.consumer.KafkaProtoWaitSampler;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import org.apache.jmeter.samplers.gui.AbstractSamplerGui;
import org.apache.jmeter.testelement.TestElement;

import javax.swing.BorderFactory;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JTextField;
import java.awt.BorderLayout;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;

public class KafkaProtoWaitSamplerGui extends AbstractSamplerGui {

    private static final long serialVersionUID = 1L;
    public static final String LABEL = "Kafka Proto Wait For Message";

    private final JTextField config = new JTextField("default", 20);
    private final JTextField alias = new JTextField(20);
    private final JComboBox<String> matchType = new JComboBox<>(MessageMatchers.TYPES);
    private final JTextField expression = new JTextField(40);
    private final JTextField expected = new JTextField(40);
    private final JTextField timeout = new JTextField("30", 8);
    private final JCheckBox consume = new JCheckBox("Consume the message (later samplers skip it)", true);
    public static final String DEFAULT_VAR = "record";
    private final JTextField resultVar = new JTextField(DEFAULT_VAR, 20);
    private final JTextField extractPath = new JTextField(40);

    public KafkaProtoWaitSamplerGui() {
        setLayout(new BorderLayout(0, 5));
        setBorder(makeBorder());
        add(makeTitlePanel(), BorderLayout.NORTH);
        JPanel form = new JPanel(new GridBagLayout());
        form.setBorder(BorderFactory.createTitledBorder("Wait for message"));
        int r = 0;
        r = row(form, r, "Consumer config name", config);
        r = row(form, r, "Topic alias", alias);
        r = row(form, r, "Match type", matchType);
        r = row(form, r, "Expression (text / regex / JSONPath / key)", expression);
        r = row(form, r, "Expected value (JSONPath: empty = exists; trace-id match: the trace-id)", expected);
        r = row(form, r, "Timeout (seconds)", timeout);
        r = row(form, r, "", consume);
        r = row(form, r, "Extract part (JSONPath, e.g. $.payload; empty = whole message)", extractPath);
        r = row(form, r, "Store result in variable (optional)", resultVar);
        row(form, r, "", new JLabel("<html>Variable <b>${record}</b> = <code>{\"key\": \"&lt;record key&gt;\", "
                + "\"message\": {&lt;message JSON or extracted part&gt;}}</code><br>"
                + "Also: <b>${record_key}</b> = record key, <b>${record_full}</b> = whole message JSON. "
                + "<br>Groovy: <code>def record = new groovy.json.JsonSlurper().parseText(vars.get('record'))"
                + "; record.key; record.message</code></html>"));
        JPanel north = new JPanel(new BorderLayout());
        north.add(form, BorderLayout.NORTH);
        add(north, BorderLayout.CENTER);
    }

    static int row(JPanel p, int r, String label, java.awt.Component c) {
        GridBagConstraints l = new GridBagConstraints();
        l.gridx = 0;
        l.gridy = r;
        l.anchor = GridBagConstraints.NORTHWEST;
        l.insets = new Insets(2, 4, 2, 8);
        p.add(new JLabel(label), l);
        GridBagConstraints f = new GridBagConstraints();
        f.gridx = 1;
        f.gridy = r;
        f.weightx = 1;
        f.fill = GridBagConstraints.HORIZONTAL;
        f.insets = new Insets(2, 0, 2, 4);
        p.add(c, f);
        return r + 1;
    }

    @Override
    public String getStaticLabel() {
        return LABEL;
    }

    @Override
    public String getLabelResource() {
        return "kafkaproto_wait_sampler";
    }

    @Override
    public TestElement createTestElement() {
        TestElement te = new KafkaProtoWaitSampler();
        modifyTestElement(te);
        return te;
    }

    @Override
    public void modifyTestElement(TestElement te) {
        configureTestElement(te);
        te.setProperty(KafkaProtoWaitSampler.P_CONFIG, config.getText().trim());
        te.setProperty(KafkaProtoWaitSampler.P_ALIAS, alias.getText().trim());
        te.setProperty(KafkaProtoWaitSampler.P_MATCH_TYPE, String.valueOf(matchType.getSelectedItem()));
        te.setProperty(KafkaProtoWaitSampler.P_EXPRESSION, expression.getText());
        te.setProperty(KafkaProtoWaitSampler.P_EXPECTED, expected.getText());
        te.setProperty(KafkaProtoWaitSampler.P_TIMEOUT, timeout.getText().trim());
        te.setProperty(KafkaProtoWaitSampler.P_CONSUME, consume.isSelected());
        te.setProperty(KafkaProtoWaitSampler.P_VAR, resultVar.getText().trim());
        te.setProperty(KafkaProtoWaitSampler.P_EXTRACT, extractPath.getText().trim());
    }

    @Override
    public void configure(TestElement te) {
        super.configure(te);
        config.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_CONFIG));
        alias.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_ALIAS));
        String t = te.getPropertyAsString(KafkaProtoWaitSampler.P_MATCH_TYPE);
        matchType.setSelectedItem(t.isEmpty() ? MessageMatchers.CONTAINS : t);
        expression.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_EXPRESSION));
        expected.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_EXPECTED));
        timeout.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_TIMEOUT, "30"));
        consume.setSelected(te.getPropertyAsBoolean(KafkaProtoWaitSampler.P_CONSUME, true));
        resultVar.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_VAR));
        extractPath.setText(te.getPropertyAsString(KafkaProtoWaitSampler.P_EXTRACT));
    }

    @Override
    public void clearGui() {
        super.clearGui();
        config.setText("default");
        alias.setText("");
        matchType.setSelectedItem(MessageMatchers.CONTAINS);
        expression.setText("");
        expected.setText("");
        timeout.setText("30");
        consume.setSelected(true);
        resultVar.setText(DEFAULT_VAR);
        extractPath.setText("");
    }
}
