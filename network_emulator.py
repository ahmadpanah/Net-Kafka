"""
Network Emulation Utility
Simulates different network conditions using Linux tc/netem
Implements the network profiles from Table 2 in the paper
"""

import subprocess
import logging
from typing import Dict

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NetworkEmulator:
    """
    Network emulation using Linux tc (traffic control) and netem
    Requires root/sudo privileges
    """
    
    # Network profiles from Table 2 in paper
    PROFILES = {
        'net-a': {
            'name': 'Stable Industrial Wi-Fi',
            'bandwidth': '50mbit',
            'latency': '20ms',
            'jitter': '2ms',
            'loss': '0.01%'
        },
        'net-b': {
            'name': 'Congested 4G LTE',
            'bandwidth': '10mbit',
            'latency': '80ms',
            'jitter': '30ms',
            'loss': '1.5%'
        },
        'net-c': {
            'name': 'Weak LoRa/3G Edge',
            'bandwidth': '2mbit',
            'latency': '300ms',
            'jitter': '100ms',
            'loss': '5.0%'
        }
    }
    
    def __init__(self, interface: str = 'eth0'):
        """
        Initialize network emulator
        
        Args:
            interface: Network interface to apply emulation (e.g., 'eth0', 'wlan0')
        """
        self.interface = interface
        self.is_active = False
        
        logger.info(f"Network Emulator initialized for interface: {interface}")
    
    def clear(self):
        """Remove all tc rules from the interface"""
        try:
            subprocess.run(
                ['sudo', 'tc', 'qdisc', 'del', 'dev', self.interface, 'root'],
                check=False,
                capture_output=True
            )
            self.is_active = False
            logger.info("Network emulation cleared")
        except Exception as e:
            logger.error(f"Failed to clear emulation: {e}")
    
    def apply_profile(self, profile_name: str):
        """
        Apply a predefined network profile
        
        Args:
            profile_name: One of 'net-a', 'net-b', 'net-c'
        """
        if profile_name not in self.PROFILES:
            logger.error(f"Unknown profile: {profile_name}")
            logger.info(f"Available profiles: {list(self.PROFILES.keys())}")
            return
        
        profile = self.PROFILES[profile_name]
        logger.info(f"Applying profile '{profile_name}': {profile['name']}")
        
        self.apply_custom(
            bandwidth=profile['bandwidth'],
            latency=profile['latency'],
            jitter=profile['jitter'],
            loss=profile['loss']
        )
    
    def apply_custom(self, bandwidth: str = None, latency: str = None,
                    jitter: str = None, loss: str = None):
        """
        Apply custom network conditions
        
        Args:
            bandwidth: Bandwidth limit (e.g., '10mbit', '1gbit')
            latency: Base latency (e.g., '50ms', '100ms')
            jitter: Latency variation (e.g., '10ms', '20ms')
            loss: Packet loss rate (e.g., '1%', '5%')
        """
        # Clear existing rules
        self.clear()
        
        # Build netem command
        cmd = ['sudo', 'tc', 'qdisc', 'add', 'dev', self.interface, 'root']
        
        # Add bandwidth limiting if specified
        if bandwidth:
            cmd.extend(['handle', '1:', 'tbf', 'rate', bandwidth, 
                       'burst', '32kbit', 'latency', '400ms'])
            
            # Create child qdisc for netem
            subprocess.run(cmd, check=True, capture_output=True)
            cmd = ['sudo', 'tc', 'qdisc', 'add', 'dev', self.interface,
                   'parent', '1:', 'handle', '10:', 'netem']
        else:
            cmd.append('netem')
        
        # Add latency
        if latency:
            cmd.extend(['delay', latency])
            if jitter:
                cmd.append(jitter)
        
        # Add packet loss
        if loss:
            cmd.extend(['loss', loss])
        
        # Execute command
        try:
            result = subprocess.run(cmd, check=True, capture_output=True, text=True)
            self.is_active = True
            logger.info(f"Network emulation applied successfully")
            logger.info(f"  Bandwidth: {bandwidth or 'unlimited'}")
            logger.info(f"  Latency: {latency or 'none'} ± {jitter or '0'}")
            logger.info(f"  Packet Loss: {loss or '0%'}")
        except subprocess.CalledProcessError as e:
            logger.error(f"Failed to apply emulation: {e}")
            logger.error(f"stderr: {e.stderr}")
            logger.info("Note: tc/netem requires root privileges. Run with sudo.")
    
    def show_stats(self):
        """Display current tc configuration"""
        try:
            result = subprocess.run(
                ['tc', 'qdisc', 'show', 'dev', self.interface],
                check=True,
                capture_output=True,
                text=True
            )
            logger.info("Current tc configuration:")
            logger.info(result.stdout)
        except subprocess.CalledProcessError as e:
            logger.error(f"Failed to show stats: {e}")


def main():
    """Interactive network emulation tool"""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Network Emulation Tool for Net-Kafka Testing'
    )
    parser.add_argument(
        '--interface',
        type=str,
        default='eth0',
        help='Network interface to emulate (default: eth0)'
    )
    parser.add_argument(
        '--profile',
        type=str,
        choices=['net-a', 'net-b', 'net-c', 'clear'],
        help='Apply predefined network profile or clear'
    )
    parser.add_argument(
        '--bandwidth',
        type=str,
        help='Custom bandwidth limit (e.g., 10mbit)'
    )
    parser.add_argument(
        '--latency',
        type=str,
        help='Custom latency (e.g., 50ms)'
    )
    parser.add_argument(
        '--jitter',
        type=str,
        help='Custom jitter (e.g., 10ms)'
    )
    parser.add_argument(
        '--loss',
        type=str,
        help='Custom packet loss (e.g., 2%%)'
    )
    parser.add_argument(
        '--show',
        action='store_true',
        help='Show current configuration'
    )
    
    args = parser.parse_args()
    
    emulator = NetworkEmulator(interface=args.interface)
    
    if args.show:
        emulator.show_stats()
    elif args.profile:
        if args.profile == 'clear':
            emulator.clear()
        else:
            emulator.apply_profile(args.profile)
    elif any([args.bandwidth, args.latency, args.jitter, args.loss]):
        emulator.apply_custom(
            bandwidth=args.bandwidth,
            latency=args.latency,
            jitter=args.jitter,
            loss=args.loss
        )
    else:
        parser.print_help()
        print("\nAvailable profiles:")
        for name, profile in NetworkEmulator.PROFILES.items():
            print(f"  {name}: {profile['name']}")
            print(f"    Bandwidth: {profile['bandwidth']}, "
                  f"Latency: {profile['latency']}±{profile['jitter']}, "
                  f"Loss: {profile['loss']}")


if __name__ == "__main__":
    main()
