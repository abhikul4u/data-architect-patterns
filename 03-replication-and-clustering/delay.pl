#!/usr/bin/perl
# A cable of adjustable length: forwards bytes between a standby and the primary, each one after a delay.
#   perl delay.pl <listen port> <primary port> <file holding the one-way delay in milliseconds>
use strict; use warnings;
use IO::Socket::INET; use IO::Select; use Socket qw(IPPROTO_TCP TCP_NODELAY); use Time::HiRes qw(time);
my ($listen, $target, $file) = @ARGV;
$SIG{CHLD} = 'IGNORE'; $SIG{PIPE} = 'IGNORE';
my $server = IO::Socket::INET->new(LocalAddr => '127.0.0.1', LocalPort => $listen, Listen => 8, ReuseAddr => 1) or die $!;
while (my $a = $server->accept) {
    if (fork) { close $a; next }
    close $server;
    my $b = IO::Socket::INET->new(PeerAddr => '127.0.0.1', PeerPort => $target) or exit;
    setsockopt($_, IPPROTO_TCP, TCP_NODELAY, 1) for $a, $b;
    my %other = ($a => $b, $b => $a);
    my $sockets = IO::Select->new($a, $b);
    my @queue;                                       # [time to deliver, receiver, bytes], in arrival order
    my ($delay, $checked) = (0, 0);
    while (1) {
        my $now = time;
        if ($now - $checked > 0.1) { open my $f, '<', $file or exit; my $ms = <$f>; $delay = ($ms || 0) / 1000; $checked = $now }
        while (@queue && $queue[0][0] <= $now) {
            my (undef, $to, $bytes) = @{shift @queue};
            while (length $bytes) { my $n = syswrite($to, $bytes); exit unless $n; substr($bytes, 0, $n) = '' }
        }
        my $wait = @queue ? $queue[0][0] - time : 0.1;
        $wait = 0 if $wait < 0;
        for my $s ($sockets->can_read($wait)) {
            exit unless sysread($s, my $bytes, 65536);
            push @queue, [time + $delay, $other{$s}, $bytes];
        }
    }
}
