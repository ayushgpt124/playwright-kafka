class Car {
  constructor(name, colour) {
    this.name = name;
    this.colour = colour;
  }

  toJSON() {
    return { name: this.name, colour: this.colour };
  }
}

module.exports = Car;
