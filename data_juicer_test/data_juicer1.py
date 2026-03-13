class Dog(object):
    def __init__(self, color, age):
        self.color = color
        self.age = age
        self._name = "Dog"


if __name__ == "__main__":
    dog = Dog("", 20)

    name = getattr(dog, "color", dog.__class__.__name__)
    print(name)
