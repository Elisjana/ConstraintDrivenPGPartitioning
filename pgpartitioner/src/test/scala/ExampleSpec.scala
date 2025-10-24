
import org.scalatest.funsuite.AnyFunSuite

class ExampleSpec extends AnyFunSuite {

  test("hello world") {
    val msg = "Hello, World!"
    println(s"[test] $msg")      // will print in the terminal
    assert(msg == "Hello, World!")
  }
}

