package com.kafkaproto.jmeter.gui;

import com.kafkaproto.jmeter.consumer.KafkaProtoConsumerConfig;
import org.apache.jmeter.config.gui.AbstractConfigGui;
import org.apache.jmeter.testelement.TestElement;

import javax.swing.BorderFactory;
import javax.swing.JCheckBox;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JTextField;
import java.awt.BorderLayout;
import java.awt.FlowLayout;

public class KafkaProtoConsumerConfigGui extends AbstractConfigGui {

    private static final long serialVersionUID = 1L;
    public static final String LABEL = "Kafka Proto Consumer Config";

    private final ConnectionPanel conn = new ConnectionPanel("Consumer", false);
    private final JCheckBox fromBeginning = new JCheckBox("Read from the beginning of the topics (default: only new messages)");
    private final JTextField maxStored = new JTextField(String.valueOf(KafkaProtoConsumerConfig.DEFAULT_MAX_STORED), 8);
    private final JTextField readyTimeout = new JTextField(
            String.valueOf(KafkaProtoConsumerConfig.DEFAULT_READY_TIMEOUT_SECONDS), 6);

    public KafkaProtoConsumerConfigGui() {
        setLayout(new BorderLayout(0, 5));
        setBorder(makeBorder());
        add(makeTitlePanel(), BorderLayout.NORTH);
        JPanel opts = new JPanel(new FlowLayout(FlowLayout.LEFT));
        opts.setBorder(BorderFactory.createTitledBorder("Readers (start at test start, stop at test end)"));
        opts.add(fromBeginning);
        opts.add(new JLabel("Max stored messages per topic:"));
        opts.add(maxStored);
        opts.add(new JLabel("Start timeout (s):"));
        opts.add(readyTimeout);
        JPanel center = new JPanel(new BorderLayout());
        center.add(conn, BorderLayout.NORTH);
        center.add(opts, BorderLayout.SOUTH);
        add(center, BorderLayout.CENTER);
    }

    @Override
    public String getStaticLabel() {
        return LABEL;
    }

    @Override
    public String getLabelResource() {
        return "kafkaproto_consumer_config";
    }

    @Override
    public TestElement createTestElement() {
        TestElement te = new KafkaProtoConsumerConfig();
        modifyTestElement(te);
        return te;
    }

    @Override
    public void modifyTestElement(TestElement te) {
        configureTestElement(te);
        conn.modify(te);
        te.setProperty(KafkaProtoConsumerConfig.P_FROM_BEGINNING, fromBeginning.isSelected());
        te.setProperty(KafkaProtoConsumerConfig.P_MAX_STORED, maxStored.getText().trim());
        te.setProperty(KafkaProtoConsumerConfig.P_READY_TIMEOUT, readyTimeout.getText().trim());
    }

    @Override
    public void configure(TestElement te) {
        super.configure(te);
        conn.configure(te);
        fromBeginning.setSelected(te.getPropertyAsBoolean(KafkaProtoConsumerConfig.P_FROM_BEGINNING));
        maxStored.setText(te.getPropertyAsString(KafkaProtoConsumerConfig.P_MAX_STORED,
                String.valueOf(KafkaProtoConsumerConfig.DEFAULT_MAX_STORED)));
        readyTimeout.setText(te.getPropertyAsString(KafkaProtoConsumerConfig.P_READY_TIMEOUT,
                String.valueOf(KafkaProtoConsumerConfig.DEFAULT_READY_TIMEOUT_SECONDS)));
    }

    @Override
    public void clearGui() {
        super.clearGui();
        conn.clear();
        fromBeginning.setSelected(false);
        maxStored.setText(String.valueOf(KafkaProtoConsumerConfig.DEFAULT_MAX_STORED));
        readyTimeout.setText(String.valueOf(KafkaProtoConsumerConfig.DEFAULT_READY_TIMEOUT_SECONDS));
    }
}
