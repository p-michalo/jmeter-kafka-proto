package com.kafkaproto.jmeter.gui;

import com.kafkaproto.jmeter.consumer.KafkaProtoLastMessagesSampler;
import org.apache.jmeter.samplers.gui.AbstractSamplerGui;
import org.apache.jmeter.testelement.TestElement;

import javax.swing.BorderFactory;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JTextField;
import java.awt.BorderLayout;
import java.awt.GridBagLayout;

/** GUI for {@link KafkaProtoLastMessagesSampler}. */
public class KafkaProtoLastMessagesSamplerGui extends AbstractSamplerGui {

    private static final long serialVersionUID = 1L;
    public static final String LABEL = "Kafka Proto Last Messages";

    private final JTextField config = new JTextField("default", 20);
    private final JTextField alias = new JTextField(20);
    private final JTextField count = new JTextField("2", 6);
    private final JTextField maxString = new JTextField("200", 6);
    private final JTextField expectedVar = new JTextField(20);
    private final JTextField resultVar = new JTextField(KafkaProtoLastMessagesSampler.DEFAULT_VAR, 20);
    private final JTextField timeout = new JTextField("30", 6);

    public KafkaProtoLastMessagesSamplerGui() {
        setLayout(new BorderLayout(0, 5));
        setBorder(makeBorder());
        add(makeTitlePanel(), BorderLayout.NORTH);
        JPanel form = new JPanel(new GridBagLayout());
        form.setBorder(BorderFactory.createTitledBorder("Last messages on a topic (like kcat -o-N -cN -e)"));
        int r = 0;
        r = KafkaProtoWaitSamplerGui.row(form, r, "Consumer config name", config);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Topic alias", alias);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Number of messages", count);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Shorten string values longer than (chars, 0 = full)", maxString);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Compare with JSON in variable (optional, name only)", expectedVar);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Result variable prefix (optional)", resultVar);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Timeout (seconds)", timeout);
        KafkaProtoWaitSamplerGui.row(form, r, "", new JLabel("<html>Reads the topic directly (not the Wait sampler's "
                + "store), oldest first. Always successful unless Kafka fails - check the response.<br>"
                + "Variables: <b>${last_count}</b>, <b>${last_1}</b>..<b>${last_N}</b> = "
                + "<code>{\"key\": ..., \"message\": {...}}</code>, <b>${last_N_equals}</b> = true/false "
                + "when a compare variable is set (N = newest).</html>"));
        JPanel north = new JPanel(new BorderLayout());
        north.add(form, BorderLayout.NORTH);
        add(north, BorderLayout.CENTER);
    }

    @Override
    public String getStaticLabel() {
        return LABEL;
    }

    @Override
    public String getLabelResource() {
        return "kafkaproto_last_sampler";
    }

    @Override
    public TestElement createTestElement() {
        TestElement te = new KafkaProtoLastMessagesSampler();
        modifyTestElement(te);
        return te;
    }

    @Override
    public void modifyTestElement(TestElement te) {
        configureTestElement(te);
        te.setProperty(KafkaProtoLastMessagesSampler.P_CONFIG, config.getText().trim());
        te.setProperty(KafkaProtoLastMessagesSampler.P_ALIAS, alias.getText().trim());
        te.setProperty(KafkaProtoLastMessagesSampler.P_COUNT, count.getText().trim());
        te.setProperty(KafkaProtoLastMessagesSampler.P_MAX_STRING, maxString.getText().trim());
        te.setProperty(KafkaProtoLastMessagesSampler.P_EXPECTED_VAR, expectedVar.getText().trim());
        te.setProperty(KafkaProtoLastMessagesSampler.P_VAR, resultVar.getText().trim());
        te.setProperty(KafkaProtoLastMessagesSampler.P_TIMEOUT, timeout.getText().trim());
    }

    @Override
    public void configure(TestElement te) {
        super.configure(te);
        config.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_CONFIG));
        alias.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_ALIAS));
        count.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_COUNT, "2"));
        maxString.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_MAX_STRING, "200"));
        expectedVar.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_EXPECTED_VAR));
        resultVar.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_VAR));
        timeout.setText(te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_TIMEOUT, "30"));
    }

    @Override
    public void clearGui() {
        super.clearGui();
        config.setText("default");
        alias.setText("");
        count.setText("2");
        maxString.setText("200");
        expectedVar.setText("");
        resultVar.setText(KafkaProtoLastMessagesSampler.DEFAULT_VAR);
        timeout.setText("30");
    }
}
