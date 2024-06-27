package org.datacenter.function;

import io.confluent.connect.avro.AvroConverter;

import java.io.Serializable;

public class SerializableAvroConverter extends AvroConverter implements Serializable {}
