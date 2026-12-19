// Ping test of a dsync bootstrapped by bootstrap-dsync.sc: pings every other participant of the dsync from the first
// one, on the dsync. If DSYNC_SERIAL is set, first waits until every participant is connected to the physical
// synchronizer with that serial, e.g. to the successor after an LSU.
// Run by `bootstrap-dsync.py --ping` (`cncluster dsync_ping`), with the console config of the bootstrap.

import com.digitalasset.canton.console.ParticipantReference

val numNodes = 4
val synchronizerName = "dedicated"
val expectedSerial: Option[Int] = sys.env.get("DSYNC_SERIAL").filter(_.nonEmpty).map(_.toInt)

val dsyncParticipants = (1 to numNodes).map(i =>
  participants.remote
    .find(_.name == s"participant$i")
    .getOrElse(sys.error(s"Node participant$i is not configured in this console"))
)

def connectedPhysicalSynchronizer(participant: ParticipantReference) =
  participant.synchronizers
    .list_connected()
    .find(_.synchronizerAlias.unwrap == synchronizerName)
    .map(_.physicalSynchronizerId)

expectedSerial.foreach { serial =>
  dsyncParticipants.foreach { participant =>
    println(s"Waiting for ${participant.name} to be connected to the physical synchronizer with serial $serial...")
    utils.retry_until_true(10.minutes) {
      // Retried also when the participant cannot be reached
      val connected = scala.util.Try(connectedPhysicalSynchronizer(participant)).toOption.flatten
      println(s"${participant.name} is connected to: ${connected.getOrElse("nothing")}")
      connected.exists(_.serial.unwrap == serial)
    }
  }
}

val pinger = dsyncParticipants.head
val synchronizerId = connectedPhysicalSynchronizer(pinger)
  .getOrElse(sys.error(s"${pinger.name} is not connected to the synchronizer $synchronizerName"))
  .logical
dsyncParticipants.tail.foreach { participant =>
  println(s"Pinging ${participant.name} from ${pinger.name}...")
  // Retried as the participants may only just have switched to a new physical synchronizer.
  utils.retry_until_true(5.minutes) {
    scala.util.Try(pinger.health.ping(participant.id, 10.seconds, synchronizerId)).isSuccess
  }
}
println("Ping test passed")
