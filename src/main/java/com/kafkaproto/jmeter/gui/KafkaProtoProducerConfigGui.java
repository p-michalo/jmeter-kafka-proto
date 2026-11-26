package com.kafkaproto.jmeter.gui;

import com.kafkaproto.jmeter.producer.KafkaProtoProducerConfig;
import org.apache.jmeter.config.gui.AbstractConfigGui;
import org.apache.jmeter.testelement.TestElement;

import javax.swing.BorderFactory;
import javax.swing.JComboBox;
import javax.swing.JLabel;
import javax.swing.JPanel;
import java.awt.BorderLayout;
import java.awt.FlowLayout;

public class KafkaProtoProducerConfigGui extends AbstractConfigGui {

    private static final long serialVersionUID = 1L;
    public static final String LABEL = "Kafka Proto Producer Config";

    private final ConnectionPanel conn = new ConnectionPanel("Producer", true);
    private final JComboBox<String> acks = new JComboBox<>(new String[]{"all", "1", "0"});

    public KafkaProtoProducerConfigGui() {
        setLayout(new BorderLayout(0, 5));
        setBorder(makeBorder());
        add(makeTitlePanel(), BorderLayout.NORTH);
        JPanel opts = new JPanel(new FlowLayout(FlowLayout.LEFT));
        opts.setBorder(BorderFactory.createTitledBorder("Producer"));
        opts.add(new JLabel("acks:"));
        opts.add(acks);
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
        return "kafkaproto_producer_config";
    }

    @Override
    public TestElement createTestElement() {
        TestElement te = new KafkaProtoProducerConfig();
        modifyTestElement(te);
        return te;
    }

    @Override
    public void modifyTestElement(TestElement te) {
        configureTestElement(te);
        conn.modify(te);
        te.setProperty(KafkaProtoProducerConfig.P_ACKS, String.valueOf(acks.getSelectedItem()));
    }

    @Override
    public void configure(TestElement te) {
        super.configure(te);
        conn.configure(te);
        String a = te.getPropertyAsString(KafkaProtoProducerConfig.P_ACKS);
        acks.setSelectedItem(a.isEmpty() ? "all" : a);
        if (acks.getSelectedItem() == null) {
            acks.setSelectedItem("all");
        }
    }

    @Override
    public void clearGui() {
        super.clearGui();
        conn.clear();
        acks.setSelectedItem("all");
    }
}
