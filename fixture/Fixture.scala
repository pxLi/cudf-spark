package fixture
import org.scalatest.funsuite.AnyFunSuite
class SelectedSuite extends AnyFunSuite {
  test("selected ScalaTest case") { assert(2 + 2 == 4) }
}
class OtherSuite extends AnyFunSuite {
  test("other ScalaTest case") { assert(3 + 3 == 6) }
}
