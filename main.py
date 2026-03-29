"""
MQTT IoT Messaging System
Demonstrates IoT sensor data communication using MQTT protocol
Uses simple in-memory broker simulation instead of external MQTT broker
"""

import warnings
warnings.filterwarnings('ignore')

import json
import time
import random
import threading
from datetime import datetime
from collections import defaultdict
from queue import Queue
import numpy as np
import pandas as pd

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

class SimpleMQTTBroker:
    """Simulated MQTT Broker for demonstration without external dependencies"""
    def __init__(self):
        self.topics = defaultdict(list)
        self.subscribers = defaultdict(list)
        self.message_count = 0
        
    def publish(self, topic, message, qos=0):
        """Publish message to topic"""
        self.topics[topic].append(message)
        self.message_count += 1
        
        # Notify subscribers
        for callback in self.subscribers[topic]:
            callback(topic, message)
            
    def subscribe(self, topic, callback):
        """Subscribe to topic"""
        if callback not in self.subscribers[topic]:
            self.subscribers[topic].append(callback)

class IoTSensorSimulator:
    """Simulate IoT sensors publishing data"""
    def __init__(self, sensor_name, sensor_type, topic):
        self.sensor_name = sensor_name
        self.sensor_type = sensor_type
        self.topic = topic
        self.data = []
        
    def generate_reading(self):
        """Generate sensor reading based on type"""
        if self.sensor_type == 'temperature':
            # Temperature between 15-30 deg C with some drift
            reading = 20 + random.gauss(0, 2) + random.uniform(-5, 5)
            return round(max(15, min(35, reading)), 2)
        
        elif self.sensor_type == 'humidity':
            # Humidity between 30-80%
            reading = 50 + random.gauss(0, 10)
            return round(max(30, min(100, reading)), 2)
        
        elif self.sensor_type == 'motion':
            # Motion: 0 (no motion) or 1 (motion detected)
            return 1 if random.random() > 0.7 else 0
        
        elif self.sensor_type == 'light':
            # Light level 0-100%
            reading = 50 + random.gauss(0, 20)
            return round(max(0, min(100, reading)), 2)
        
        return None
    
    def publish_reading(self, broker):
        """Publish sensor reading"""
        reading = self.generate_reading()
        message = {
            'sensor_name': self.sensor_name,
            'sensor_type': self.sensor_type,
            'value': reading,
            'unit': self._get_unit(),
            'timestamp': datetime.now().isoformat()
        }
        
        broker.publish(self.topic, json.dumps(message))
        self.data.append(message)
        
        return message
    
    def _get_unit(self):
        """Get unit for sensor type"""
        units = {
            'temperature': 'deg C',
            'humidity': '%',
            'motion': 'boolean',
            'light': '%'
        }
        return units.get(self.sensor_type, '')

class MQTTSubscriber:
    """Subscribe to MQTT topics and collect data"""
    def __init__(self, name):
        self.name = name
        self.messages = []
        self.topic_counts = defaultdict(int)
        self.start_time = None
        self.end_time = None
        
    def on_message(self, topic, message):
        """Callback when message received"""
        if self.start_time is None:
            self.start_time = time.time()
        self.end_time = time.time()
        
        data = json.loads(message)
        self.messages.append({
            'topic': topic,
            'data': data,
            'received_at': datetime.now().isoformat()
        })
        self.topic_counts[topic] += 1

class IoTSystemAnalyzer:
    def __init__(self):
        self.broker = SimpleMQTTBroker()
        self.sensors = []
        self.subscriber = MQTTSubscriber('gateway')
        self.results = {
            'system_stats': {},
            'sensor_data_samples': [],
            'messages_by_topic': {},
            'data_statistics': {}
        }
        
    def setup_sensors(self):
        """Initialize IoT sensors"""
        print("Setting up IoT sensors...")
        
        sensor_configs = [
            ('LivingRoom_Temp', 'temperature', 'home/living_room/temperature'),
            ('LivingRoom_Humidity', 'humidity', 'home/living_room/humidity'),
            ('Bedroom_Temp', 'temperature', 'home/bedroom/temperature'),
            ('Bedroom_Motion', 'motion', 'home/bedroom/motion'),
            ('Kitchen_Light', 'light', 'home/kitchen/light'),
            ('Garage_Motion', 'motion', 'home/garage/motion'),
        ]
        
        for sensor_name, sensor_type, topic in sensor_configs:
            sensor = IoTSensorSimulator(sensor_name, sensor_type, topic)
            self.sensors.append(sensor)
            
            # Subscribe to sensor topic
            self.broker.subscribe(topic, self.subscriber.on_message)
        
        print(f"[OK] Setup {len(self.sensors)} sensors")
        for sensor in self.sensors:
            print(f"  {sensor.sensor_name}: {sensor.topic}")
        
    def simulate_publishing(self, num_readings=20):
        """Simulate sensors publishing data"""
        print(f"\nSimulating sensor data publication ({num_readings} readings)...")
        
        for round_num in range(num_readings):
            print(f"  Round {round_num + 1}/{num_readings}...", end='', flush=True)
            
            # Each sensor publishes
            for sensor in self.sensors:
                sensor.publish_reading(self.broker)
            
            print(f" Published {len(self.sensors)} readings")
            time.sleep(0.1)  # Small delay between rounds
        
        print(f"[OK] Total messages published: {self.broker.message_count}")
        self.results['system_stats']['total_messages'] = self.broker.message_count
        
    def collect_and_analyze(self):
        """Collect published data and perform analysis"""
        print("\nAnalyzing collected data...")
        
        # Collect all messages by topic
        messages_by_topic = defaultdict(list)
        for message in self.subscriber.messages:
            topic = message['topic']
            messages_by_topic[topic].append(message['data'])
        
        self.results['system_stats']['unique_topics'] = len(messages_by_topic)
        self.results['system_stats']['total_messages_received'] = len(self.subscriber.messages)
        
        print(f"[OK] Received {len(self.subscriber.messages)} messages from {len(messages_by_topic)} topics")
        
        # Analyze each topic
        for topic, messages in messages_by_topic.items():
            topic_analysis = {
                'topic': topic,
                'message_count': len(messages),
                'samples': []
            }
            
            # Extract numerical values
            if messages:
                values = [msg.get('value') for msg in messages if isinstance(msg.get('value'), (int, float))]
                
                if values:
                    topic_analysis['statistics'] = {
                        'min': float(np.min(values)),
                        'max': float(np.max(values)),
                        'mean': float(np.mean(values)),
                        'std': float(np.std(values))
                    }
                    
                    # Store samples
                    topic_analysis['samples'] = [
                        {
                            'value': msg.get('value'),
                            'timestamp': msg.get('timestamp')
                        }
                        for msg in messages[:5]  # First 5 samples
                    ]
                    
                    print(f"\n  {topic}")
                    print(f"    Messages: {len(messages)}")
                    print(f"    Mean: {topic_analysis['statistics']['mean']:.2f}")
                    print(f"    Range: [{topic_analysis['statistics']['min']:.2f}, {topic_analysis['statistics']['max']:.2f}]")
            
            self.results['messages_by_topic'][topic] = topic_analysis
        
    def generate_data_report(self):
        """Generate summary report"""
        print("\nGenerating performance report...")
        
        total_msgs = self.results['system_stats']['total_messages_received']
        elapsed_time = self.subscriber.end_time - self.subscriber.start_time if \
                       self.subscriber.start_time else 0
        
        throughput = total_msgs / elapsed_time if elapsed_time > 0 else 0
        
        report = {
            'report_time': datetime.now().isoformat(),
            'total_messages': total_msgs,
            'unique_topics': self.results['system_stats']['unique_topics'],
            'elapsed_time_seconds': round(elapsed_time, 2),
            'throughput_messages_per_second': round(throughput, 2),
            'average_message_size_bytes': 150,  # Estimated
            'topics': []
        }
        
        for topic, data in self.results['messages_by_topic'].items():
            topic_info = {
                'name': topic,
                'message_count': data['message_count'],
                'statistics': data.get('statistics', {})
            }
            report['topics'].append(topic_info)
        
        self.results['performance_report'] = report
        
        print("[OK] Performance Report:")
        print(f"  Total Messages: {report['total_messages']}")
        print(f"  Topics: {report['unique_topics']}")
        print(f"  Throughput: {report['throughput_messages_per_second']:.2f} msg/sec")
        print(f"  Duration: {report['elapsed_time_seconds']}s")
        
    def visualize_data(self):
        """Visualize collected data"""
        print("\nGenerating visualizations...")
        
        fig, axes = plt.subplots(2, 2, figsize=(12, 8))
        fig.suptitle('MQTT IoT Sensor System Analytics', fontsize=14, fontweight='bold')
        
        # 1. Messages by topic
        topics = []
        msg_counts = []
        for topic, data in self.results['messages_by_topic'].items():
            short_name = topic.split('/')[-1]
            topics.append(short_name)
            msg_counts.append(data['message_count'])
        
        axes[0, 0].bar(range(len(topics)), msg_counts, color='steelblue', alpha=0.8)
        axes[0, 0].set_ylabel('Message Count')
        axes[0, 0].set_title('Messages per Topic')
        axes[0, 0].set_xticks(range(len(topics)))
        axes[0, 0].set_xticklabels(topics, rotation=45, ha='right')
        axes[0, 0].grid(alpha=0.3, axis='y')
        
        # 2. Temperature data (if available)
        temp_topics = [t for t in self.results['messages_by_topic'].keys() if 'temperature' in t]
        if temp_topics:
            temp_values = []
            temp_labels = []
            for topic in temp_topics:
                data = self.results['messages_by_topic'][topic]
                if 'statistics' in data:
                    temp_values.append(data['statistics']['mean'])
                    temp_labels.append(topic.split('/')[-2])
            
            axes[0, 1].bar(range(len(temp_labels)), temp_values, color='coral', alpha=0.8)
            axes[0, 1].set_ylabel('Temperature (deg C)')
            axes[0, 1].set_title('Average Temperature by Location')
            axes[0, 1].set_xticks(range(len(temp_labels)))
            axes[0, 1].set_xticklabels(temp_labels, rotation=45, ha='right')
            axes[0, 1].grid(alpha=0.3, axis='y')
        
        # 3. Humidity data (if available)
        humidity_topics = [t for t in self.results['messages_by_topic'].keys() if 'humidity' in t]
        if humidity_topics:
            humidity_values = []
            humidity_labels = []
            for topic in humidity_topics:
                data = self.results['messages_by_topic'][topic]
                if 'statistics' in data:
                    humidity_values.append(data['statistics']['mean'])
                    humidity_labels.append(topic.split('/')[-2])
            
            axes[1, 0].bar(range(len(humidity_labels)), humidity_values, color='green', alpha=0.8)
            axes[1, 0].set_ylabel('Humidity (%)')
            axes[1, 0].set_title('Average Humidity by Location')
            axes[1, 0].set_xticks(range(len(humidity_labels)))
            axes[1, 0].set_xticklabels(humidity_labels, rotation=45, ha='right')
            axes[1, 0].set_ylim([0, 100])
            axes[1, 0].grid(alpha=0.3, axis='y')
        
        # 4. System metrics
        report = self.results.get('performance_report', {})
        metrics_labels = ['Total\nMessages', 'Topics']
        metrics_values = [report.get('total_messages', 0), report.get('unique_topics', 0)]
        
        colors = ['purple', 'orange']
        axes[1, 1].bar(range(len(metrics_labels)), metrics_values, color=colors, alpha=0.8)
        axes[1, 1].set_ylabel('Count')
        axes[1, 1].set_title('System Metrics')
        axes[1, 1].set_xticks(range(len(metrics_labels)))
        axes[1, 1].set_xticklabels(metrics_labels)
        axes[1, 1].grid(alpha=0.3, axis='y')
        
        # Add value labels
        for i, (label, value) in enumerate(zip(metrics_labels, metrics_values)):
            axes[1, 1].text(i, value, str(int(value)), ha='center', va='bottom', fontweight='bold')
        
        plt.tight_layout()
        plt.savefig('mqtt_analytics.png', dpi=100, bbox_inches='tight')
        print("[OK] Saved: mqtt_analytics.png")
        plt.close()
        
    def save_results(self):
        """Save results to JSON"""
        print("\nSaving results...")
        
        output_file = 'mqtt_results.json'
        with open(output_file, 'w') as f:
            json.dump(self.results, f, indent=2)
        
        print(f"[OK] Results saved to {output_file}")
        
        # Save raw messages
        messages_file = 'mqtt_messages.json'
        with open(messages_file, 'w') as f:
            json.dump(self.subscriber.messages[:100], f, indent=2)  # Save first 100
        
        print(f"[OK] Messages saved to {messages_file}")
        
    def run(self):
        """Run complete IoT system simulation"""
        print("="*60)
        print("MQTT IoT Sensor System Simulation")
        print("="*60)
        
        self.setup_sensors()
        self.simulate_publishing(num_readings=20)
        self.collect_and_analyze()
        self.generate_data_report()
        self.visualize_data()
        self.save_results()
        
        print("\n" + "="*60)
        print("IoT System Simulation Complete!")
        print("="*60)

if __name__ == "__main__":
    analyzer = IoTSystemAnalyzer()
    analyzer.run()
