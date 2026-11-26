package com.kafkaproto.jmeter.gui;

import com.kafkaproto.jmeter.producer.KafkaProtoProducerSampler;
import org.apache.jmeter.samplers.gui.AbstractSamplerGui;
import org.apache.jmeter.testelement.TestElement;

import javax.swing.BorderFactory;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import java.awt.BorderLayout;
import java.awt.GridBagLayout;

public class KafkaProtoProducerSamplerGui extends AbstractSamplerGui {

    private static final long serialVersionUID = 1L;
    public static final String LABEL = "Kafka Proto Send Message";

    private final JTextField config = new JTextField("default", 20);
    private final JTextField alias = new JTextField(20);
    private final JTextField key = new JTextField(40);
    private final JTextField timeout = new JTextField("30", 8);
    private final JTextArea message = new JTextArea(18, 60);
    private final JTextArea headers = new JTextArea(3, 60);

    public KafkaProtoProducerSamplerGui() {
        setLayout(new BorderLayout(0, 5));
        setBorder(makeBorder());
        add(makeTitlePanel(), BorderLayout.NORTH);
        JPanel form = new JPanel(new GridBagLayout());
        form.setBorder(BorderFactory.createTitledBorder("Send message"));
        int r = 0;
        r = KafkaProtoWaitSamplerGui.row(form, r, "Producer config name", config);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Topic alias", alias);
        r = KafkaProtoWaitSamplerGui.row(form, r, "Message key (optional)", key);
        KafkaProtoWaitSamplerGui.row(form, r, "Send timeout (seconds)", timeout);
        JPanel body = new JPanel(new BorderLayout());
        body.setBorder(BorderFactory.createTitledBorder("Message (JSON, converted to protobuf)"));
        body.add(new JScrollPane(message), BorderLayout.CENTER);
        add(form, BorderLayout.NORTH);
        JPanel head = new JPanel(new BorderLayout());
        head.setBorder(BorderFactory.createTitledBorder(
                "Record headers (one 'name: value' per line, e.g. uber-trace-id: ${trace_ctx}; empty value = not sent)"));
        head.add(new JScrollPane(headers), BorderLayout.CENTER);
        JPanel center = new JPanel(new BorderLayout());
        center.add(head, BorderLayout.NORTH);
        center.add(body, BorderLayout.CENTER);
        add(center, BorderLayout.CENTER);
    }

    @Override
    public String getStaticLabel() {
        return LABEL;
    }

    @Override
    public String getLabelResource() {
        return "kafkaproto_producer_sampler";
    }

    @Override
    public TestElement createTestElement() {
        TestElement te = new KafkaProtoProducerSampler();
        modifyTestElement(te);
        return te;
    }

    @Override
    public void modifyTestElement(TestElement te) {
        configureTestElement(te);
        te.setProperty(KafkaProtoProducerSampler.P_CONFIG, config.getText().trim());
        te.setProperty(KafkaProtoProducerSampler.P_ALIAS, alias.getText().trim());
        te.setProperty(KafkaProtoProducerSampler.P_KEY, key.getText());
        te.setProperty(KafkaProtoProducerSampler.P_TIMEOUT, timeout.getText().trim());
        te.setProperty(KafkaProtoProducerSampler.P_MESSAGE, message.getText());
        te.setProperty(KafkaProtoProducerSampler.P_HEADERS, headers.getText());
    }

    @Override
    public void configure(TestElement te) {
        super.configure(te);
        config.setText(te.getPropertyAsString(KafkaProtoProducerSampler.P_CONFIG));
        alias.setText(te.getPropertyAsString(KafkaProtoProducerSampler.P_ALIAS));
        key.setText(te.getPropertyAsString(KafkaProtoProducerSampler.P_KEY));
        timeout.setText(te.getPropertyAsString(KafkaProtoProducerSampler.P_TIMEOUT, "30"));
        message.setText(te.getPropertyAsString(KafkaProtoProducerSampler.P_MESSAGE));
        message.setCaretPosition(0);
        headers.setText(te.getPropertyAsString(KafkaProtoProducerSampler.P_HEADERS));
    }

    @Override
    public void clearGui() {
        super.clearGui();
        config.setText("default");
        alias.setText("");
        key.setText("");
        timeout.setText("30");
        message.setText("");
        headers.setText("");
    }
}
